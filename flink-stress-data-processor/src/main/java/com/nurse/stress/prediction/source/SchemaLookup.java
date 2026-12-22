package com.nurse.stress.prediction.source;

import org.apache.avro.Schema;

/** Writer schemas by Schema Registry id. Implementations cache; a failed lookup is not cached. */
public interface SchemaLookup {

    /** The writer schema and its subject version for a registry id. */
    Entry byId(int id) throws UnknownSchemaException, RegistryUnavailableException;

    final class Entry {
        public final Schema schema;
        /** "v3" for subject version 3, or "id-N" when the id is not under the subject. */
        public final String label;

        public Entry(Schema schema, String label) {
            this.schema = schema;
            this.label = label;
        }
    }

    /** The registry answered: no schema with this id. */
    class UnknownSchemaException extends Exception {
        public UnknownSchemaException(String msg) {
            super(msg);
        }
    }

    /** The registry could not be asked (down, timeout, unexpected answer). */
    class RegistryUnavailableException extends Exception {
        public RegistryUnavailableException(String msg) {
            super(msg);
        }
    }
}
