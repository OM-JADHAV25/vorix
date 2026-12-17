-- Production Managed PostgreSQL Compatibility Preflight Gate (Q-G3 / S2)
-- Must pass BEFORE deploying context-service migrations on any managed PostgreSQL provider.
DO $$
DECLARE
    v_server_num INTEGER;
    v_vector_ver TEXT;
BEGIN
    SELECT current_setting('server_version_num')::INTEGER INTO v_server_num;
    IF v_server_num < 160000 THEN
        RAISE EXCEPTION 'Vorix requires PostgreSQL >= 16.0 (server_version_num >= 160000), found %', v_server_num;
    END IF;

    SELECT default_version
      INTO v_vector_ver
      FROM pg_available_extensions
     WHERE name = 'vector';

    IF v_vector_ver IS NULL THEN
        RAISE EXCEPTION 'Vorix context-service requires pgvector >= 0.8.0, but extension "vector" is not available.';
    END IF;

    IF string_to_array(regexp_replace(v_vector_ver, '[^0-9.].*$', ''), '.')::int[] < ARRAY[0, 8, 0] THEN
        RAISE EXCEPTION 'Vorix context-service requires pgvector >= 0.8.0 (for hnsw.iterative_scan), found %', v_vector_ver;
    END IF;

    RAISE NOTICE 'Vorix PostgreSQL preflight PASSED: server_version_num=%, pgvector=%', v_server_num, v_vector_ver;
END $$;
