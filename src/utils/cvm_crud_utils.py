#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM CRUD Utils - Biblioteca Ultra Robusta para Operações SQL
Sistema de CRUD completo com conversão automática para DataFrames
"""

import sqlite3
import pandas as pd
import logging
import os
import json
from typing import Union, List, Dict, Any, Optional, Tuple
from contextlib import contextmanager
import time
from datetime import datetime
import hashlib
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue

class CVMCRUDUtils:
    """
    Classe principal para operações CRUD ultra robustas com SQLite
    """
    
    def __init__(self, db_path: str, max_connections: int = 10, timeout: int = 30):
        """
        Inicializa o sistema CRUD
        
        Args:
            db_path: Caminho para o banco SQLite
            max_connections: Número máximo de conexões simultâneas
            timeout: Timeout para operações de banco
        """
        self.db_path = db_path
        self.max_connections = max_connections
        self.timeout = timeout
        self.connection_pool = queue.Queue(maxsize=max_connections)
        self._lock = threading.Lock()
        self.logger = self._setup_logger()
        
        # Inicializar pool de conexões
        self._init_connection_pool()
        
        # Cache para queries frequentes
        self._query_cache = {}
        self._cache_ttl = 300  # 5 minutos
        
        # Estatísticas de performance
        self.stats = {
            'queries_executed': 0,
            'total_execution_time': 0,
            'cache_hits': 0,
            'cache_misses': 0
        }
    
    def _setup_logger(self) -> logging.Logger:
        """Configura o sistema de logging"""
        logger = logging.getLogger(f'CVMCRUD_{os.path.basename(self.db_path)}')
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def _init_connection_pool(self):
        """Inicializa o pool de conexões"""
        for _ in range(self.max_connections):
            conn = self._create_connection()
            if conn:
                self.connection_pool.put(conn)
    
    def _create_connection(self) -> Optional[sqlite3.Connection]:
        """Cria uma nova conexão com o banco"""
        try:
            conn = sqlite3.connect(
                self.db_path,
                timeout=self.timeout,
                check_same_thread=False
            )
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA cache_size=10000")
            conn.execute("PRAGMA temp_store=MEMORY")
            return conn
        except Exception as e:
            self.logger.error(f"Erro ao criar conexão: {e}")
            return None
    
    @contextmanager
    def get_connection(self):
        """Context manager para obter conexão do pool"""
        conn = None
        try:
            conn = self.connection_pool.get(timeout=30)
            yield conn
        except queue.Empty:
            # Se não houver conexões disponíveis, criar uma nova
            conn = self._create_connection()
            if conn:
                yield conn
            else:
                raise Exception("Não foi possível obter conexão com o banco")
        finally:
            if conn:
                # Retornar conexão ao pool se ainda estiver válida
                try:
                    conn.execute("SELECT 1")
                    self.connection_pool.put(conn)
                except:
                    # Se a conexão estiver corrompida, criar uma nova
                    new_conn = self._create_connection()
                    if new_conn:
                        self.connection_pool.put(new_conn)
    
    def execute_query(self, query: str, params: tuple = None, 
                     return_df: bool = True, cache: bool = False) -> Union[pd.DataFrame, List[tuple], None]:
        """
        Executa uma query SQL e retorna DataFrame ou lista de tuplas
        
        Args:
            query: Query SQL a ser executada
            params: Parâmetros para a query (opcional)
            return_df: Se True, retorna DataFrame; se False, lista de tuplas
            cache: Se True, usa cache para queries idênticas
            
        Returns:
            DataFrame, lista de tuplas ou None em caso de erro
        """
        start_time = time.time()
        
        # Verificar cache se habilitado
        if cache:
            cache_key = self._get_cache_key(query, params)
            if cache_key in self._query_cache:
                cached_result = self._query_cache[cache_key]
                if time.time() - cached_result['timestamp'] < self._cache_ttl:
                    self.stats['cache_hits'] += 1
                    return cached_result['data']
                else:
                    del self._query_cache[cache_key]
        
        try:
            with self.get_connection() as conn:
                if return_df:
                    if params:
                        df = pd.read_sql_query(query, conn, params=params)
                    else:
                        df = pd.read_sql_query(query, conn)
                    
                    # Garantir que sempre retorne DataFrame, mesmo vazio
                    if df.empty:
                        df = pd.DataFrame()
                    
                    result = df
                else:
                    cursor = conn.cursor()
                    if params:
                        cursor.execute(query, params)
                    else:
                        cursor.execute(query)
                    
                    if query.strip().upper().startswith('SELECT'):
                        result = cursor.fetchall()
                    else:
                        result = cursor.fetchall()
                        conn.commit()
                
                # Atualizar estatísticas
                execution_time = time.time() - start_time
                self.stats['queries_executed'] += 1
                self.stats['total_execution_time'] += execution_time
                
                # Armazenar no cache se habilitado
                if cache:
                    cache_key = self._get_cache_key(query, params)
                    self._query_cache[cache_key] = {
                        'data': result,
                        'timestamp': time.time()
                    }
                
                self.logger.info(f"Query executada em {execution_time:.3f}s: {query[:100]}...")
                return result
                
        except Exception as e:
            self.logger.error(f"Erro ao executar query: {e}")
            self.logger.error(f"Query: {query}")
            if params:
                self.logger.error(f"Parâmetros: {params}")
            
            # Retornar DataFrame vazio em caso de erro
            if return_df:
                return pd.DataFrame()
            return []
    
    def _get_cache_key(self, query: str, params: tuple = None) -> str:
        """Gera chave única para cache"""
        key_data = f"{query}_{str(params) if params else 'None'}"
        return hashlib.md5(key_data.encode()).hexdigest()
    
    def query_to_dataframe(self, query: str, params: tuple = None, 
                          cache: bool = True) -> pd.DataFrame:
        """
        Executa query e retorna DataFrame (método principal para uso)
        
        Args:
            query: Query SQL
            params: Parâmetros (opcional)
            cache: Usar cache (padrão: True)
            
        Returns:
            DataFrame com resultados ou DataFrame vazio
        """
        return self.execute_query(query, params, return_df=True, cache=cache)
    
    def execute_many(self, query: str, params_list: List[tuple]) -> bool:
        """
        Executa múltiplas operações em lote
        
        Args:
            query: Query SQL com placeholders
            params_list: Lista de parâmetros
            
        Returns:
            True se sucesso, False caso contrário
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.executemany(query, params_list)
                conn.commit()
                
                self.logger.info(f"Executadas {len(params_list)} operações em lote")
                return True
                
        except Exception as e:
            self.logger.error(f"Erro ao executar operações em lote: {e}")
            return False
    
    def insert_dataframe(self, table_name: str, df: pd.DataFrame, 
                        if_exists: str = 'append', index: bool = False) -> bool:
        """
        Insere DataFrame em tabela SQLite
        
        Args:
            table_name: Nome da tabela
            df: DataFrame a ser inserido
            if_exists: Comportamento se tabela existir ('fail', 'replace', 'append')
            index: Incluir índice do DataFrame
            
        Returns:
            True se sucesso, False caso contrário
        """
        if df.empty:
            self.logger.warning(f"DataFrame vazio para tabela {table_name}")
            return True
        
        try:
            with self.get_connection() as conn:
                df.to_sql(
                    table_name, 
                    conn, 
                    if_exists=if_exists, 
                    index=index,
                    method='multi'
                )
                conn.commit()
                
                self.logger.info(f"Inseridos {len(df)} registros na tabela {table_name}")
                return True
                
        except Exception as e:
            self.logger.error(f"Erro ao inserir DataFrame na tabela {table_name}: {e}")
            return False
    
    def create_table_from_dataframe(self, table_name: str, df: pd.DataFrame, 
                                   primary_key: str = None, indexes: List[str] = None) -> bool:
        """
        Cria tabela baseada na estrutura do DataFrame
        
        Args:
            table_name: Nome da tabela
            df: DataFrame de referência
            primary_key: Coluna chave primária
            indexes: Lista de colunas para índices
            
        Returns:
            True se sucesso, False caso contrário
        """
        try:
            with self.get_connection() as conn:
                # Criar tabela
                df.head(0).to_sql(table_name, conn, if_exists='replace', index=False)
                
                # Adicionar chave primária se especificada
                if primary_key and primary_key in df.columns:
                    conn.execute(f"CREATE UNIQUE INDEX idx_{table_name}_{primary_key} ON {table_name}({primary_key})")
                
                # Adicionar índices se especificados
                if indexes:
                    for col in indexes:
                        if col in df.columns:
                            conn.execute(f"CREATE INDEX idx_{table_name}_{col} ON {table_name}({col})")
                
                conn.commit()
                
                self.logger.info(f"Tabela {table_name} criada com sucesso")
                return True
                
        except Exception as e:
            self.logger.error(f"Erro ao criar tabela {table_name}: {e}")
            return False
    
    def get_table_info(self, table_name: str) -> Dict[str, Any]:
        """
        Obtém informações detalhadas sobre uma tabela
        
        Args:
            table_name: Nome da tabela
            
        Returns:
            Dicionário com informações da tabela
        """
        try:
            with self.get_connection() as conn:
                # Informações básicas
                cursor = conn.cursor()
                cursor.execute(f"PRAGMA table_info({table_name})")
                columns_info = cursor.fetchall()
                
                # Contagem de registros
                cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
                row_count = cursor.fetchone()[0]
                
                # Tamanho da tabela
                cursor.execute(f"PRAGMA page_count")
                page_count = cursor.fetchone()[0]
                cursor.execute(f"PRAGMA page_size")
                page_size = cursor.fetchone()[0]
                table_size = page_count * page_size
                
                # Índices
                cursor.execute(f"PRAGMA index_list({table_name})")
                indexes = cursor.fetchall()
                
                return {
                    'table_name': table_name,
                    'columns': [{'name': col[1], 'type': col[2], 'not_null': col[3], 'default': col[4], 'primary_key': col[5]} for col in columns_info],
                    'row_count': row_count,
                    'table_size_bytes': table_size,
                    'indexes': [idx[1] for idx in indexes],
                    'last_updated': datetime.now().isoformat()
                }
                
        except Exception as e:
            self.logger.error(f"Erro ao obter informações da tabela {table_name}: {e}")
            return {}
    
    def get_all_tables(self) -> List[str]:
        """Retorna lista de todas as tabelas no banco"""
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
                return [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Erro ao listar tabelas: {e}")
            return []
    
    def backup_table(self, table_name: str, backup_path: str) -> bool:
        """
        Cria backup de uma tabela específica
        
        Args:
            table_name: Nome da tabela
            backup_path: Caminho para o arquivo de backup
            
        Returns:
            True se sucesso, False caso contrário
        """
        try:
            # Ler dados da tabela
            df = self.query_to_dataframe(f"SELECT * FROM {table_name}")
            
            # Salvar backup
            if backup_path.endswith('.csv'):
                df.to_csv(backup_path, index=False)
            elif backup_path.endswith('.parquet'):
                df.to_parquet(backup_path, index=False)
            else:
                df.to_csv(backup_path + '.csv', index=False)
            
            self.logger.info(f"Backup da tabela {table_name} criado em {backup_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Erro ao criar backup da tabela {table_name}: {e}")
            return False
    
    def vacuum_database(self) -> bool:
        """Executa VACUUM no banco para otimizar espaço"""
        try:
            with self.get_connection() as conn:
                conn.execute("VACUUM")
                conn.commit()
                
                self.logger.info("VACUUM executado com sucesso")
                return True
                
        except Exception as e:
            self.logger.error(f"Erro ao executar VACUUM: {e}")
            return False
    
    def get_performance_stats(self) -> Dict[str, Any]:
        """Retorna estatísticas de performance"""
        return {
            **self.stats,
            'avg_execution_time': self.stats['total_execution_time'] / max(self.stats['queries_executed'], 1),
            'cache_hit_rate': self.stats['cache_hits'] / max(self.stats['queries_executed'], 1),
            'active_connections': self.connection_pool.qsize(),
            'max_connections': self.max_connections
        }
    
    def clear_cache(self):
        """Limpa o cache de queries"""
        self._query_cache.clear()
        self.logger.info("Cache limpo")
    
    def close_all_connections(self):
        """Fecha todas as conexões do pool"""
        while not self.connection_pool.empty():
            try:
                conn = self.connection_pool.get_nowait()
                conn.close()
            except queue.Empty:
                break
        
        self.logger.info("Todas as conexões fechadas")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close_all_connections()


# Funções utilitárias para uso direto
def quick_query(db_path: str, query: str, params: tuple = None) -> pd.DataFrame:
    """
    Função rápida para executar uma query e retornar DataFrame
    
    Args:
        db_path: Caminho para o banco
        query: Query SQL
        params: Parâmetros (opcional)
        
    Returns:
        DataFrame com resultados
    """
    with CVMCRUDUtils(db_path) as crud:
        return crud.query_to_dataframe(query, params)


def quick_insert(db_path: str, table_name: str, df: pd.DataFrame) -> bool:
    """
    Função rápida para inserir DataFrame em tabela
    
    Args:
        db_path: Caminho para o banco
        table_name: Nome da tabela
        df: DataFrame a ser inserido
        
    Returns:
        True se sucesso, False caso contrário
    """
    with CVMCRUDUtils(db_path) as crud:
        return crud.insert_dataframe(table_name, df)


def get_table_schema(db_path: str, table_name: str) -> Dict[str, Any]:
    """
    Função rápida para obter schema de uma tabela
    
    Args:
        db_path: Caminho para o banco
        table_name: Nome da tabela
        
    Returns:
        Dicionário com informações da tabela
    """
    with CVMCRUDUtils(db_path) as crud:
        return crud.get_table_info(table_name)
