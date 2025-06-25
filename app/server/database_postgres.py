#!/usr/bin/env python3
# PostgreSQL Database module for the server

import os
import datetime
import pandas as pd
import threading
import queue
import logging
import contextlib
import json
import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from sqlalchemy import create_engine, text
from sqlalchemy.pool import QueuePool

logger = logging.getLogger(__name__)

class DatabasePostgres:
    """Thread-safe PostgreSQL database using connection pooling for storing client info and query history"""
    
    def __init__(self, host='localhost', port=5432, database='arrest_data', 
                 user='arrest_user', password='arrest_password', pool_size=10):
        """Initialize PostgreSQL database pool and create tables if they don't exist"""
        self.host = host
        self.port = port
        self.database = database
        self.user = user
        self.password = password
        self.pool_size = pool_size
        self._closed = False
        
        # Lock for initializing/closing the pool safely
        self._init_lock = threading.Lock()
        
        # Initialize connection pool
        self._initialize_pool()
        
        # Ensure tables exist (using a pooled connection)
        try:
            conn = self.get_connection()
            if conn:
                self.create_tables(conn)
        except Exception as e:
            logger.error(f"Error creating tables during init: {e}", exc_info=True)
            raise
        finally:
            if conn:
                self.return_connection(conn)

    def _initialize_pool(self):
        """Initialize PostgreSQL connection pool."""
        with self._init_lock:
            if self._closed:
                raise RuntimeError("Database pool is closed.")
            
            logger.info(f"Initializing PostgreSQL connection pool (size {self.pool_size})...")
            
            try:
                # Create connection pool
                self._pool = psycopg2.pool.ThreadedConnectionPool(
                    minconn=1,
                    maxconn=self.pool_size,
                    host=self.host,
                    port=self.port,
                    database=self.database,
                    user=self.user,
                    password=self.password,
                    cursor_factory=RealDictCursor
                )
                
                logger.info(f"PostgreSQL connection pool initialized with {self.pool_size} connections.")
                
            except psycopg2.Error as e:
                logger.error(f"Failed to create PostgreSQL connection pool: {e}", exc_info=True)
                raise RuntimeError(f"Failed to initialize PostgreSQL connection pool: {e}") from e

    def get_connection(self):
        """Get a connection from the pool."""
        if self._closed:
            raise RuntimeError("Database pool is closed.")
        
        try:
            conn = self._pool.getconn()
            logger.debug(f"Acquired PostgreSQL connection {id(conn)} from pool")
            return conn
        except Exception as e:
            logger.error(f"Error getting connection from pool: {e}", exc_info=True)
            raise TimeoutError("Failed to get database connection from pool.")

    def return_connection(self, conn):
        """Return a connection to the pool."""
        if conn is None:
            return
        
        if self._closed:
            try:
                conn.close()
            except Exception as e:
                logger.warning(f"Error closing connection {id(conn)} after pool shutdown: {e}", exc_info=True)
            return
        
        try:
            self._pool.putconn(conn)
            logger.debug(f"Returned PostgreSQL connection {id(conn)} to pool")
        except Exception as e:
            logger.error(f"Error returning connection {id(conn)} to pool: {e}. Closing connection.", exc_info=True)
            try:
                conn.close()
            except Exception as close_e:
                logger.error(f"Error closing connection {id(conn)} after failing to return to pool: {close_e}", exc_info=True)

    def close_all_connections(self):
        """Close all connections in the pool and shut down the pool."""
        with self._init_lock:
            if self._closed:
                return  # Already closed
            
            logger.info("Closing all PostgreSQL database connections in the pool...")
            self._closed = True
            
            try:
                self._pool.closeall()
                logger.info("PostgreSQL connection pool shutdown complete.")
            except Exception as e:
                logger.error(f"Error during PostgreSQL pool shutdown: {e}", exc_info=True)

    @contextlib.contextmanager
    def get_connection_context(self):
        """Context manager for getting and returning a connection."""
        conn = None
        try:
            conn = self.get_connection()
            yield conn
        finally:
            if conn:
                self.return_connection(conn)

    def create_tables(self, conn):
        """Create tables if they don't exist using a provided connection."""
        cursor = conn.cursor()
        
        # Set search path to arrest_data schema
        cursor.execute("SET search_path TO arrest_data, public;")
        
        # Create clients table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS clients (
            id SERIAL PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            nickname VARCHAR(100) NOT NULL UNIQUE,
            email VARCHAR(255) NOT NULL UNIQUE,
            password VARCHAR(255) NOT NULL,
            registration_date TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
        )
        ''')
        
        # Create sessions table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS sessions (
            id SERIAL PRIMARY KEY,
            client_id INTEGER NOT NULL,
            address VARCHAR(45) NOT NULL,
            start_time TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
            end_time TIMESTAMP WITH TIME ZONE,
            FOREIGN KEY (client_id) REFERENCES clients (id) ON DELETE CASCADE
        )
        ''')
        
        # Create queries table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS queries (
            id SERIAL PRIMARY KEY,
            client_id INTEGER NOT NULL,
            session_id INTEGER NOT NULL,
            query_type VARCHAR(100) NOT NULL,
            parameters TEXT,
            timestamp TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (client_id) REFERENCES clients (id) ON DELETE CASCADE,
            FOREIGN KEY (session_id) REFERENCES sessions (id) ON DELETE CASCADE
        )
        ''')
        
        # Create messages table
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS messages (
            id SERIAL PRIMARY KEY,
            sender_type VARCHAR(50) NOT NULL,
            sender_id INTEGER NOT NULL,
            recipient_type VARCHAR(50) NOT NULL,
            recipient_id INTEGER NOT NULL,
            message TEXT NOT NULL,
            timestamp TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
            read BOOLEAN DEFAULT FALSE
        )
        ''')
        
        # Create indexes for better performance
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_clients_email ON clients (email)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_clients_nickname ON clients (nickname)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_sessions_client_id ON sessions (client_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_sessions_start_time ON sessions (start_time)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_queries_client_id ON queries (client_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_queries_session_id ON queries (session_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_queries_timestamp ON queries (timestamp)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_queries_query_type ON queries (query_type)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_messages_recipient ON messages (recipient_type, recipient_id)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_messages_read ON messages (read)")
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_messages_timestamp ON messages (timestamp)")
        
        conn.commit()
    
    def register_client(self, name, nickname, email, password):
        """Register a new client"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute("SELECT * FROM clients WHERE nickname = %s OR email = %s", (nickname, email))
                if cursor.fetchone():
                    return False
                
                cursor.execute(
                    "INSERT INTO clients (name, nickname, email, password) VALUES (%s, %s, %s, %s)",
                    (name, nickname, email, password)
                )
                conn.commit()
                return True
            except psycopg2.Error as e:
                logger.error(f"PostgreSQL Error registering client {nickname}: {e}", exc_info=True)
                conn.rollback()
                raise
    
    def check_login(self, email, password):
        """Check login credentials and return client info if valid"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM clients WHERE email = %s AND password = %s", (email, password))
            row = cursor.fetchone()
            if row:
                return dict(row)
            else:
                return None
    
    def start_session(self, client_id, address):
        """Start a new session for a client and return its ID and start time."""
        start_time = datetime.datetime.now(datetime.timezone.utc).isoformat()
        session_id = None
        
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(
                    "INSERT INTO sessions (client_id, address, start_time) VALUES (%s, %s, %s) RETURNING id",
                    (client_id, address, start_time)
                )
                session_id = cursor.fetchone()['id']
                conn.commit()
            except psycopg2.Error as e:
                logger.error(f"PostgreSQL Error starting session for client {client_id}: {e}", exc_info=True)
                conn.rollback()
                raise
        
        if session_id:
            return {'id': session_id, 'start_time': start_time}
        else:
            raise Exception(f"Failed to obtain session ID for client {client_id} after insert.")
    
    def end_session(self, session_id):
        """End a session"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE sessions SET end_time = CURRENT_TIMESTAMP WHERE id = %s",
                (session_id,)
            )
            conn.commit()
    
    def log_query(self, client_id, session_id, query_type, parameters=None):
        """Log a query"""
        parameters_str = json.dumps(parameters) if parameters else None
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO queries (client_id, session_id, query_type, parameters) VALUES (%s, %s, %s, %s) RETURNING id",
                (client_id, session_id, query_type, parameters_str)
            )
            query_id = cursor.fetchone()['id']
            conn.commit()
            return query_id
    
    def add_message(self, sender_type, sender_id, recipient_type, recipient_id, message):
        """Add a message to the database"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO messages (sender_type, sender_id, recipient_type, recipient_id, message) VALUES (%s, %s, %s, %s, %s) RETURNING id",
                (sender_type, sender_id, recipient_type, recipient_id, message)
            )
            message_id = cursor.fetchone()['id']
            conn.commit()
            return message_id
    
    def get_client_by_id(self, client_id):
        """Get client information by ID"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM clients WHERE id = %s", (client_id,))
            row = cursor.fetchone()
            return dict(row) if row else None
    
    def get_all_clients(self):
        """Get all registered clients including their last login time."""
        try:
            with self.get_connection_context() as conn:
                cursor = conn.cursor()
                
                query = """
                    SELECT 
                        c.id, 
                        c.nickname, 
                        c.registration_date,
                        (SELECT MAX(s.start_time) FROM sessions s WHERE s.client_id = c.id) as last_seen,
                        (SELECT COUNT(*) FROM queries q WHERE q.client_id = c.id) as total_queries
                    FROM clients c
                    ORDER BY c.registration_date DESC;
                """
                
                cursor.execute(query)
                clients = cursor.fetchall()
                return [dict(row) for row in clients]
        except psycopg2.Error as sql_err:
            logger.error(f"PostgreSQL error fetching all clients: {sql_err}", exc_info=True)
            return []
        except Exception as e:
            logger.error(f"Error fetching all clients: {e}", exc_info=True)
            return []
    
    def get_client_queries(self, client_id):
        """Get all queries for a client"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT * FROM queries WHERE client_id = %s ORDER BY timestamp DESC",
                (client_id,)
            )
            return [dict(row) for row in cursor.fetchall()]
    
    def get_query_stats(self):
        """Get statistics about queries"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT query_type, COUNT(*) as count FROM queries GROUP BY query_type ORDER BY count DESC"
            )
            return [dict(row) for row in cursor.fetchall()]
    
    def get_client_by_nickname(self, nickname):
        """Get client by nickname"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM clients WHERE nickname = %s", (nickname,))
            row = cursor.fetchone()
            return dict(row) if row else None
    
    def get_active_sessions(self):
        """Get all active sessions"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            SELECT s.id as session_id, c.id as client_id, c.name, c.nickname, s.start_time as login_time, s.address as ip_address
            FROM sessions s
            JOIN clients c ON s.client_id = c.id
            WHERE s.end_time IS NULL
            """)
            return [dict(row) for row in cursor.fetchall()]
    
    def get_messages_for_client(self, client_id):
        """Get all unread messages for a client"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute("""
            SELECT id, sender_type, sender_id, message, timestamp
            FROM messages
            WHERE ((recipient_type = 'client' AND recipient_id = %s)
                OR recipient_type = 'all')
            AND read = FALSE
            ORDER BY timestamp DESC
            """, (client_id,))
            return [dict(row) for row in cursor.fetchall()]
    
    def mark_message_as_read(self, message_id):
        """Mark a message as read"""
        with self.get_connection_context() as conn:
            cursor = conn.cursor()
            cursor.execute("UPDATE messages SET read = TRUE WHERE id = %s", (message_id,))
            conn.commit()
    
    def get_client_details_by_id(self, client_id):
        """Get detailed information for a specific client ID."""
        details = {}
        try:
            with self.get_connection_context() as conn:
                cursor = conn.cursor()

                # 1. Get basic client info
                cursor.execute("SELECT id, name, nickname, email, registration_date FROM clients WHERE id = %s", (client_id,))
                client_row = cursor.fetchone()
                if not client_row:
                    logger.warning(f"No client found with ID {client_id} for details.")
                    return None
                details = dict(client_row)

                cursor.execute("SELECT MAX(start_time) FROM sessions WHERE client_id = %s", (client_id,))
                last_login_result = cursor.fetchone()
                details['last_login'] = last_login_result['max'] if last_login_result and last_login_result['max'] else None

                # 2. Get query statistics
                cursor.execute("""
                    SELECT query_type, COUNT(*) as count
                    FROM queries
                    WHERE client_id = %s
                    GROUP BY query_type
                    ORDER BY count DESC
                """, (client_id,))
                query_stats = cursor.fetchall()
                details['query_stats'] = [dict(row) for row in query_stats]

                # 3. Get recent session history (e.g., last 10 sessions)
                cursor.execute("""
                    SELECT id, start_time, end_time, address,
                           EXTRACT(EPOCH FROM (end_time - start_time)) as duration_seconds
                    FROM sessions
                    WHERE client_id = %s
                    ORDER BY start_time DESC
                    LIMIT 10
                """, (client_id,))
                session_history = cursor.fetchall()
                details['session_history'] = [dict(row) for row in session_history]

            logger.info(f"Successfully fetched details for client ID {client_id}")
            return details

        except psycopg2.Error as sql_err:
            logger.error(f"PostgreSQL error fetching details for client ID {client_id}: {sql_err}", exc_info=True)
            return details
        except Exception as e:
            logger.error(f"Unexpected error fetching details for client ID {client_id}: {e}", exc_info=True)
            return details

    def get_daily_query_counts(self):
        """Get daily counts for each query type."""
        query = """
            SELECT
                DATE(timestamp) as query_date,
                query_type,
                COUNT(*) as count
            FROM queries
            GROUP BY query_date, query_type
            ORDER BY query_date ASC, query_type ASC;
        """
        try:
            with self.get_connection_context() as conn:
                cursor = conn.cursor()
                cursor.execute(query)
                results = cursor.fetchall()
                return [dict(row) for row in results]
        except psycopg2.Error as sql_err:
            logger.error(f"PostgreSQL error fetching daily query counts: {sql_err}", exc_info=True)
            return []
        except Exception as e:
            logger.error(f"Unexpected error fetching daily query counts: {e}", exc_info=True)
            return [] 