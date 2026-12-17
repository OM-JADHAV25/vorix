-- Vorix unified local/CI PostgreSQL initialization script
-- Target image: pgvector/pgvector:0.8.7-pg16 (shm_size: 1gb)

CREATE DATABASE vorix_auth_db;
CREATE DATABASE vorix_project_db;
CREATE DATABASE vorix_git_db;
CREATE DATABASE vorix_context_db;
CREATE DATABASE vorix_agent_db;

\connect vorix_context_db;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pgcrypto;
