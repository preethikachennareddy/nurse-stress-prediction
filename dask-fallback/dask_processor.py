"""
Dask-based fallback processor for stress prediction.
Processes larger batches with lower frequency when Flink/Spark is overloaded.
"""
import os
import time
import logging
import yaml
import json
import requests
from kafka import KafkaConsumer
from influxdb import InfluxDBClient
import pandas as pd
import dask.dataframe as dd
from dask.distributed import Client, LocalCluster
from typing import List, Dict, Optional
import numpy as np

from stress_ml.features import FEATURE_NAMES, windowed_features
from schema_registry import SensorDecoder

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DaskStressProcessor:
    def __init__(self, config_path: str = "config.yaml"):
        with open(config_path, 'r') as f:
            self.config = yaml.safe_load(f)
        
        # Initialize Kafka consumer
        self.consumer = KafkaConsumer(
            self.config['kafka']['topic'],
            bootstrap_servers=self.config['kafka']['bootstrap_servers'],
            group_id=self.config['kafka']['group_id'],
            auto_offset_reset=self.config['kafka']['auto_offset_reset'],
            enable_auto_commit=self.config['kafka']['enable_auto_commit'],
            auto_commit_interval_ms=self.config['kafka']['auto_commit_interval_ms'],
            value_deserializer=lambda m: m  # Raw bytes, will decode Avro manually
        )
        
        # Same decoding as the Flink job: Confluent-framed (writer schema from the registry) or
        # plain Avro with the current or an older schema (schema_registry.SensorDecoder).
        self.decoder = SensorDecoder(os.getenv("SCHEMA_REGISTRY_URL", ""), "/schemas")
        
        # Initialize InfluxDB client
        influx_url = self.config['influxdb']['url']
        host = influx_url.replace('http://', '').split(':')[0]
        port = int(influx_url.split(':')[-1])
        
        self.influx_client = InfluxDBClient(
            host=host,
            port=port,
            database=self.config['influxdb']['database']
        )
        
        # Window size comes from the served model, same contract as the Flink job
        base = self.config['ml_service']['endpoint'].rsplit('/', 1)[0]
        self.predict_url = base + "/predict"
        self.window_seconds = self._model_window_seconds(base)

        # Initialize Dask
        self.dask_client = self._init_dask()
        
        self.batch_size = self.config['processing']['batch_size']
        self.batch_timeout = self.config['processing']['batch_timeout_seconds']
        self.checkpoint_interval = self.config['processing']['checkpoint_interval']
        
        self.running = False
        self.batch_count = 0
        
    def _model_window_seconds(self, base: str) -> int:
        for _ in range(30):
            try:
                return int(requests.get(base + "/model", timeout=3).json()["window_seconds"])
            except Exception:
                time.sleep(2)
        return 30

    def _init_dask(self) -> Optional[Client]:
        """Initialize Dask client (local or distributed)."""
        try:
            scheduler_addr = self.config['dask']['scheduler_address']
            
            if scheduler_addr:
                # Connect to existing Dask cluster
                logger.info(f"Connecting to Dask scheduler at {scheduler_addr}")
                client = Client(scheduler_addr)
            else:
                # Create local cluster
                logger.info("Starting local Dask cluster")
                cluster = LocalCluster(
                    n_workers=self.config['dask']['n_workers'],
                    threads_per_worker=self.config['dask']['threads_per_worker'],
                    memory_limit=self.config['dask']['memory_limit']
                )
                client = Client(cluster)
            
            logger.info(f"Dask dashboard: {client.dashboard_link}")
            return client
            
        except Exception as e:
            logger.warning(f"Could not initialize Dask cluster: {e}")
            logger.info("Will process without Dask parallelization")
            return None
    
    def decode_avro(self, raw_bytes: bytes) -> Dict:
        """Decode Avro message."""
        rec = self.decoder.decode(raw_bytes)
        if rec is None:
            raise ValueError("not decodable with any known schema")
        return rec
    
    def collect_batch(self) -> List[Dict]:
        """Collect a batch of messages from Kafka."""
        batch = []
        start_time = time.time()
        
        logger.info(f"Collecting batch (target size: {self.batch_size})...")
        
        while len(batch) < self.batch_size:
            # Check timeout
            if time.time() - start_time > self.batch_timeout:
                logger.info(f"Batch timeout reached, processing {len(batch)} messages")
                break
            
            # Poll for messages
            messages = self.consumer.poll(timeout_ms=1000, max_records=100)
            
            if not messages:
                continue
            
            for topic_partition, records in messages.items():
                for record in records:
                    try:
                        decoded = self.decode_avro(record.value)
                        batch.append(decoded)
                        
                        if len(batch) >= self.batch_size:
                            break
                    except Exception as e:
                        logger.error(f"Error decoding message: {e}")
                
                if len(batch) >= self.batch_size:
                    break
        
        logger.info(f"Collected {len(batch)} messages in {time.time() - start_time:.2f}s")
        return batch
    
    def process_batch(self, batch: List[Dict]) -> pd.DataFrame:
        """
        Process a batch of sensor data with the same window features as the
        Flink job (shared stress_ml/features.py), then score each window with
        the prediction service.
        """
        if not batch:
            return pd.DataFrame()

        df = pd.DataFrame(batch).dropna(subset=["X", "Y", "Z", "EDA", "HR", "TEMP", "id", "datetime"])
        ts = pd.to_datetime(df["datetime"], format="ISO8601", utc=True, errors="coerce")
        df = df[ts.notna()]
        epoch = pd.Timestamp("1970-01-01", tz="UTC")
        df["ts_ms"] = ((ts[ts.notna()] - epoch) // pd.Timedelta(milliseconds=1)).astype("int64")

        windows = windowed_features(df, self.window_seconds, min_fill=0.0)
        logger.info(f"Aggregated {len(df)} records into {len(windows)} nurse windows")

        predictions = []
        for _, row in windows.iterrows():
            level = self.predict_stress(row)
            if level is None:
                continue  # no made-up default: a missing score is better than a wrong one
            out = {"id": row["id"], "window_start": int(row["window_start"]),
                   "n_events": int(row["n_events"]), "stress_level": level}
            out.update({f: float(row[f]) for f in FEATURE_NAMES})
            predictions.append(out)
        return pd.DataFrame(predictions)

    def predict_stress(self, row) -> Optional[int]:
        """POST one window's features to the prediction service."""
        body = {"nurse_id": str(row["id"]), "window_seconds": self.window_seconds,
                "window_start_ms": int(row["window_start"]),
                "features": {f: float(row[f]) for f in FEATURE_NAMES}}
        for attempt in range(self.config['ml_service']['retry_attempts']):
            try:
                response = requests.post(self.predict_url, json=body,
                                         timeout=self.config['ml_service']['timeout_seconds'])
                if response.status_code == 200:
                    return int(response.json()["stress_level"])
                logger.warning(f"ML service returned {response.status_code}: {response.text[:200]}")
                if response.status_code < 500:
                    return None
            except Exception as e:
                logger.error(f"Error calling ML service (attempt {attempt + 1}): {e}")
                time.sleep(1)
        return None

    def write_to_influxdb(self, results: pd.DataFrame):
        """Write results to InfluxDB."""
        if results.empty:
            return
        
        points = []
        for _, row in results.iterrows():
            fields = {f: float(row[f]) for f in FEATURE_NAMES}
            fields.update({"stress_level": int(row["stress_level"]), "n_events": int(row["n_events"])})
            points.append({
                "measurement": self.config['influxdb']['measurement'],
                "tags": {"id": str(row['id']), "source": "dask-fallback"},
                "time": int(row["window_start"]),
                "fields": fields,
            })

        try:
            self.influx_client.write_points(points, time_precision='ms')
            logger.info(f"Wrote {len(points)} points to InfluxDB")
        except Exception as e:
            logger.error(f"Error writing to InfluxDB: {e}")
    
    def run(self):
        """Main processing loop."""
        logger.info("Starting Dask fallback processor...")
        logger.info(f"Batch size: {self.batch_size}, Timeout: {self.batch_timeout}s")
        
        self.running = True
        
        try:
            while self.running:
                # Collect batch from Kafka
                batch = self.collect_batch()
                
                if not batch:
                    logger.info("No messages received, waiting...")
                    time.sleep(5)
                    continue
                
                # Process batch
                start_time = time.time()
                results = self.process_batch(batch)
                processing_time = time.time() - start_time
                
                logger.info(f"Processed batch in {processing_time:.2f}s")
                
                # Write to InfluxDB
                self.write_to_influxdb(results)
                
                # Commit Kafka offsets
                self.consumer.commit()
                
                self.batch_count += 1
                
                if self.batch_count % self.checkpoint_interval == 0:
                    logger.info(f"Checkpoint: Processed {self.batch_count} batches")
                
        except KeyboardInterrupt:
            logger.info("Processor stopped by user")
        except Exception as e:
            logger.error(f"Error in processing loop: {e}", exc_info=True)
        finally:
            self.stop()
    
    def stop(self):
        """Clean shutdown."""
        logger.info("Stopping Dask processor...")
        self.running = False
        
        if self.consumer:
            self.consumer.close()
        
        if self.dask_client:
            self.dask_client.close()
        
        logger.info("Dask processor stopped")


if __name__ == "__main__":
    processor = DaskStressProcessor()
    processor.run()
