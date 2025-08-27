#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM Data Processor - Sistema de Processamento Ultra Robusto
Processamento automático de todas as bases baixadas da CVM
"""

import os
import sys
import pandas as pd
import zipfile
import logging
import yaml
import time
import sqlite3
from datetime import datetime
from typing import Dict, List, Optional, Any, Tuple
from pathlib import Path
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue
import shutil
import json
import hashlib
from dataclasses import dataclass
from enum import Enum

# Adicionar src ao path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))
from utils.cvm_crud_utils import CVMCRUDUtils


class ProcessingStatus(Enum):
    """Status possíveis para processamento"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    VALIDATING = "validating"


@dataclass
class ProcessingTask:
    """Representa uma tarefa de processamento"""
    file_path: str
    file_name: str
    category: str
    description: str
    status: ProcessingStatus
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    error_message: str = ""
    records_processed: int = 0
    tables_created: List[str] = None
    processing_time: float = 0.0


class CVMDataProcessor:
    """
    Sistema de processamento ultra robusto para bases da CVM
    """
    
    def __init__(self, config_path: str = "config/cvm_config.yaml"):
        """
        Inicializa o processador
        
        Args:
            config_path: Caminho para arquivo de configuração
        """
        self.config_path = config_path
        self.config = self._load_config()
        self.logger = self._setup_logger()
        
        # Diretórios
        self.data_dir = Path(self.config['database']['path']).parent
        self.temp_dir = Path(self.config['download']['temp_dir'])
        self.backup_dir = Path(self.config['database']['backup_path'])
        
        # Banco de dados
        self.db_path = self.config['database']['path']
        self.crud = CVMCRUDUtils(self.db_path)
        
        # Pool de threads para processamento paralelo
        self.max_workers = self.config['processing']['max_workers']
        self.executor = ThreadPoolExecutor(max_workers=self.max_workers)
        
        # Fila de tarefas
        self.task_queue = queue.Queue()
        self.completed_tasks = []
        self.failed_tasks = []
        
        # Estatísticas
        self.stats = {
            'total_files': 0,
            'processed_files': 0,
            'failed_files': 0,
            'total_records_processed': 0,
            'tables_created': 0,
            'start_time': None,
            'end_time': None
        }
        
        # Inicializar banco de dados
        self._init_database()
    
    def _load_config(self) -> Dict[str, Any]:
        """Carrega configuração do arquivo YAML"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                return yaml.safe_load(f)
        except Exception as e:
            raise Exception(f"Erro ao carregar configuração: {e}")
    
    def _setup_logger(self) -> logging.Logger:
        """Configura o sistema de logging"""
        logger = logging.getLogger('CVMDataProcessor')
        logger.setLevel(logging.INFO)
        
        # Handler para arquivo
        log_file = self.config['logging']['file']
        file_handler = logging.FileHandler(log_file, encoding='utf-8')
        file_handler.setLevel(logging.INFO)
        
        # Handler para console
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        
        # Formatter
        formatter = logging.Formatter(self.config['logging']['format'])
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)
        
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)
        
        return logger
    
    def _init_database(self):
        """Inicializa banco de dados para processamento"""
        try:
            # Tabela de controle de processamento
            create_table_sql = """
            CREATE TABLE IF NOT EXISTS processing_control (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_path TEXT NOT NULL,
                file_name TEXT NOT NULL,
                category TEXT NOT NULL,
                description TEXT,
                status TEXT NOT NULL,
                start_time TEXT,
                end_time TEXT,
                error_message TEXT,
                records_processed INTEGER DEFAULT 0,
                tables_created TEXT,
                processing_time REAL DEFAULT 0.0,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
            """
            self.crud.execute_query(create_table_sql, return_df=False)
            
            # Tabela de estatísticas de processamento
            create_stats_sql = """
            CREATE TABLE IF NOT EXISTS processing_stats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                total_files INTEGER DEFAULT 0,
                processed_files INTEGER DEFAULT 0,
                failed_files INTEGER DEFAULT 0,
                total_records_processed INTEGER DEFAULT 0,
                tables_created INTEGER DEFAULT 0,
                start_time TEXT,
                end_time TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
            """
            self.crud.execute_query(create_stats_sql, return_df=False)
            
            self.logger.info("Banco de dados de processamento inicializado")
            
        except Exception as e:
            self.logger.error(f"Erro ao inicializar banco de dados: {e}")
    
    def process_all_files(self, force_reprocess: bool = False) -> Dict[str, Any]:
        """
        Processa todos os arquivos baixados
        
        Args:
            force_reprocess: Se True, força reprocessamento mesmo se já processado
            
        Returns:
            Dicionário com resultados do processamento
        """
        self.logger.info("🔄 INICIANDO PROCESSAMENTO COMPLETO DE TODAS AS BASES")
        self.stats['start_time'] = datetime.now()
        
        try:
            # Obter lista de arquivos para processar
            files_to_process = self._get_files_to_process(force_reprocess)
            
            if not files_to_process:
                self.logger.warning("Nenhum arquivo encontrado para processamento")
                return {'status': 'no_files', 'message': 'Nenhum arquivo encontrado'}
            
            self.stats['total_files'] = len(files_to_process)
            self.logger.info(f"Encontrados {len(files_to_process)} arquivos para processamento")
            
            # Executar processamento em paralelo
            futures = []
            for file_info in files_to_process:
                future = self.executor.submit(self._process_file, file_info)
                futures.append((future, file_info))
            
            # Aguardar conclusão
            for future, file_info in futures:
                try:
                    result = future.result()
                    if result:
                        self.completed_tasks.append(file_info)
                        self.stats['processed_files'] += 1
                        self.stats['total_records_processed'] += file_info.get('records_processed', 0)
                        self.stats['tables_created'] += len(file_info.get('tables_created', []))
                    else:
                        self.failed_tasks.append(file_info)
                        self.stats['failed_files'] += 1
                except Exception as e:
                    self.logger.error(f"Erro no processamento de {file_info['file_name']}: {e}")
                    file_info['status'] = ProcessingStatus.FAILED.value
                    file_info['error_message'] = str(e)
                    self.failed_tasks.append(file_info)
                    self.stats['failed_files'] += 1
            
            # Finalizar estatísticas
            self.stats['end_time'] = datetime.now()
            
            # Salvar estatísticas no banco
            self._save_processing_stats()
            
            # Relatório final
            self._generate_processing_report()
            
            # Otimizar banco se configurado
            if self.config['database']['vacuum_after_operations']:
                self.logger.info("Executando VACUUM para otimizar banco...")
                self.crud.vacuum_database()
            
            return {
                'status': 'completed',
                'total_files': self.stats['total_files'],
                'processed_files': self.stats['processed_files'],
                'failed_files': self.stats['failed_files'],
                'total_records_processed': self.stats['total_records_processed'],
                'tables_created': self.stats['tables_created'],
                'duration': str(self.stats['end_time'] - self.stats['start_time'])
            }
            
        except Exception as e:
            self.logger.error(f"Erro durante processamento completo: {e}")
            return {'status': 'error', 'message': str(e)}
    
    def _get_files_to_process(self, force_reprocess: bool = False) -> List[Dict[str, Any]]:
        """
        Obtém lista de arquivos para processamento
        
        Args:
            force_reprocess: Se True, força reprocessamento
            
        Returns:
            Lista de arquivos para processamento
        """
        files_to_process = []
        
        try:
            # Verificar arquivos no diretório temporário
            if self.temp_dir.exists():
                for file_path in self.temp_dir.rglob("*.zip"):
                    file_info = {
                        'file_path': str(file_path),
                        'file_name': file_path.name,
                        'category': self._determine_category(file_path.name),
                        'description': self._get_file_description(file_path.name),
                        'status': ProcessingStatus.PENDING.value,
                        'records_processed': 0,
                        'tables_created': [],
                        'processing_time': 0.0
                    }
                    
                    # Verificar se já foi processado
                    if not force_reprocess and self._is_already_processed(file_path.name):
                        self.logger.info(f"Arquivo já processado: {file_path.name}")
                        continue
                    
                    files_to_process.append(file_info)
            
            # Verificar arquivos no diretório de dados
            if self.data_dir.exists():
                for file_path in self.data_dir.rglob("*.zip"):
                    if file_path.parent != self.temp_dir:  # Evitar duplicatas
                        file_info = {
                            'file_path': str(file_path),
                            'file_name': file_path.name,
                            'category': self._determine_category(file_path.name),
                            'description': self._get_file_description(file_path.name),
                            'status': ProcessingStatus.PENDING.value,
                            'records_processed': 0,
                            'tables_created': [],
                            'processing_time': 0.0
                        }
                        
                        if not force_reprocess and self._is_already_processed(file_path.name):
                            continue
                        
                        files_to_process.append(file_info)
            
            return files_to_process
            
        except Exception as e:
            self.logger.error(f"Erro ao obter arquivos para processamento: {e}")
            return []
    
    def _determine_category(self, filename: str) -> str:
        """Determina categoria do arquivo baseado no nome"""
        filename_lower = filename.lower()
        
        if 'fi_' in filename_lower or 'fundos_investimento' in filename_lower:
            return 'fundos_investimento'
        elif 'fii_' in filename_lower or 'fundos_imobiliarios' in filename_lower:
            return 'fundos_imobiliarios'
        elif 'fp_' in filename_lower or 'fundos_previdencia' in filename_lower:
            return 'fundos_previdencia'
        elif 'admin' in filename_lower or 'administradores' in filename_lower:
            return 'administradores'
        else:
            return 'outros'
    
    def _get_file_description(self, filename: str) -> str:
        """Obtém descrição do arquivo baseado no nome"""
        filename_lower = filename.lower()
        
        if 'cadastro' in filename_lower or 'inf_estatu' in filename_lower:
            return 'Cadastro'
        elif 'informe_diario' in filename_lower or 'inf_diario' in filename_lower:
            return 'Informe Diário'
        elif 'demonstracao' in filename_lower or 'inf_anual' in filename_lower:
            return 'Demonstração Anual'
        elif 'perfil_mensal' in filename_lower:
            return 'Perfil Mensal'
        else:
            return 'Dados'
    
    def _is_already_processed(self, filename: str) -> bool:
        """Verifica se arquivo já foi processado"""
        try:
            query = "SELECT COUNT(*) FROM processing_control WHERE file_name = ? AND status = 'completed'"
            result = self.crud.execute_query(query, (filename,), return_df=False)
            return result[0] > 0 if result else False
        except Exception as e:
            self.logger.error(f"Erro ao verificar se arquivo foi processado: {e}")
            return False
    
    def _process_file(self, file_info: Dict[str, Any]) -> bool:
        """
        Processa um arquivo específico
        
        Args:
            file_info: Informações do arquivo
            
        Returns:
            True se sucesso, False caso contrário
        """
        file_info['status'] = ProcessingStatus.PROCESSING.value
        file_info['start_time'] = datetime.now()
        start_time = time.time()
        
        try:
            self.logger.info(f"🔄 Processando arquivo: {file_info['file_name']}")
            
            # Verificar se é arquivo ZIP
            if not file_info['file_name'].endswith('.zip'):
                self.logger.warning(f"Arquivo não é ZIP: {file_info['file_name']}")
                return False
            
            # Extrair arquivo ZIP
            extracted_files = self._extract_zip_file(file_info['file_path'])
            if not extracted_files:
                self.logger.error(f"Falha ao extrair ZIP: {file_info['file_name']}")
                return False
            
            # Processar cada arquivo extraído
            total_records = 0
            tables_created = []
            
            for extracted_file in extracted_files:
                try:
                    # Determinar tipo de arquivo
                    file_type = self._determine_file_type(extracted_file)
                    
                    # Ler dados
                    df = self._read_data_file(extracted_file, file_type)
                    
                    if df is not None and not df.empty:
                        # Processar dados
                        processed_df = self._process_dataframe(df, file_type, file_info['category'])
                        
                        # Salvar no banco
                        table_name = self._generate_table_name(file_info['file_name'], file_type)
                        if self._save_to_database(processed_df, table_name, file_info['category']):
                            tables_created.append(table_name)
                            total_records += len(processed_df)
                            
                            self.logger.info(f"✅ Tabela {table_name} criada com {len(processed_df)} registros")
                        else:
                            self.logger.error(f"❌ Falha ao salvar tabela {table_name}")
                    
                    # Limpar arquivo extraído
                    os.remove(extracted_file)
                    
                except Exception as e:
                    self.logger.error(f"Erro ao processar arquivo extraído {extracted_file}: {e}")
                    continue
            
            # Atualizar estatísticas
            file_info['records_processed'] = total_records
            file_info['tables_created'] = tables_created
            file_info['processing_time'] = time.time() - start_time
            file_info['status'] = ProcessingStatus.COMPLETED.value
            file_info['end_time'] = datetime.now()
            
            # Salvar no banco de controle
            self._save_processing_task_to_db(file_info)
            
            self.logger.info(f"✅ Processamento concluído: {file_info['file_name']} - {total_records} registros, {len(tables_created)} tabelas")
            return True
            
        except Exception as e:
            file_info['status'] = ProcessingStatus.FAILED.value
            file_info['error_message'] = str(e)
            file_info['end_time'] = datetime.now()
            file_info['processing_time'] = time.time() - start_time
            
            self.logger.error(f"❌ Erro no processamento de {file_info['file_name']}: {e}")
            return False
    
    def _extract_zip_file(self, zip_path: str) -> List[str]:
        """
        Extrai arquivo ZIP
        
        Args:
            zip_path: Caminho para o arquivo ZIP
            
        Returns:
            Lista de arquivos extraídos
        """
        try:
            extracted_files = []
            
            with zipfile.ZipFile(zip_path, 'r') as zip_file:
                # Verificar integridade
                if zip_file.testzip() is not None:
                    raise Exception("Arquivo ZIP corrompido")
                
                # Extrair para diretório temporário
                extract_dir = self.temp_dir / f"extract_{int(time.time())}"
                extract_dir.mkdir(parents=True, exist_ok=True)
                
                zip_file.extractall(extract_dir)
                
                # Listar arquivos extraídos
                for file_path in extract_dir.rglob("*"):
                    if file_path.is_file():
                        extracted_files.append(str(file_path))
            
            return extracted_files
            
        except Exception as e:
            self.logger.error(f"Erro ao extrair ZIP {zip_path}: {e}")
            return []
    
    def _determine_file_type(self, file_path: str) -> str:
        """Determina tipo do arquivo baseado na extensão e conteúdo"""
        file_path_lower = file_path.lower()
        
        if file_path_lower.endswith('.csv'):
            return 'csv'
        elif file_path_lower.endswith('.txt'):
            return 'txt'
        elif file_path_lower.endswith('.dat'):
            return 'dat'
        else:
            return 'unknown'
    
    def _read_data_file(self, file_path: str, file_type: str) -> Optional[pd.DataFrame]:
        """
        Lê arquivo de dados
        
        Args:
            file_path: Caminho para o arquivo
            file_type: Tipo do arquivo
            
        Returns:
            DataFrame com os dados ou None
        """
        try:
            if file_type == 'csv':
                # Tentar diferentes encodings
                encodings = ['utf-8', 'latin1', 'iso-8859-1', 'cp1252']
                
                for encoding in encodings:
                    try:
                        df = pd.read_csv(file_path, encoding=encoding, low_memory=False)
                        self.logger.info(f"Arquivo {file_path} lido com encoding {encoding}")
                        return df
                    except UnicodeDecodeError:
                        continue
                    except Exception as e:
                        self.logger.warning(f"Erro ao ler com encoding {encoding}: {e}")
                        continue
                
                self.logger.error(f"Falha ao ler arquivo {file_path} com todos os encodings")
                return None
                
            elif file_type == 'txt':
                # Arquivo de texto - tentar como CSV
                return pd.read_csv(file_path, sep='\t', low_memory=False)
                
            elif file_type == 'dat':
                # Arquivo de dados - tentar como CSV com separador fixo
                return pd.read_csv(file_path, sep='|', low_memory=False)
                
            else:
                self.logger.warning(f"Tipo de arquivo não suportado: {file_type}")
                return None
                
        except Exception as e:
            self.logger.error(f"Erro ao ler arquivo {file_path}: {e}")
            return None
    
    def _process_dataframe(self, df: pd.DataFrame, file_type: str, category: str) -> pd.DataFrame:
        """
        Processa DataFrame para padronização
        
        Args:
            df: DataFrame original
            file_type: Tipo do arquivo
            category: Categoria dos dados
            
        Returns:
            DataFrame processado
        """
        try:
            # Fazer cópia para não modificar original
            processed_df = df.copy()
            
            # Limpar nomes das colunas
            processed_df.columns = processed_df.columns.str.strip().str.lower().str.replace(' ', '_')
            
            # Remover colunas vazias
            processed_df = processed_df.dropna(how='all', axis=1)
            
            # Remover linhas completamente vazias
            processed_df = processed_df.dropna(how='all', axis=0)
            
            # Converter tipos de dados
            processed_df = self._convert_data_types(processed_df, category)
            
            # Adicionar metadados
            processed_df['_processed_at'] = datetime.now()
            processed_df['_source_file'] = file_type
            processed_df['_category'] = category
            
            return processed_df
            
        except Exception as e:
            self.logger.error(f"Erro ao processar DataFrame: {e}")
            return df
    
    def _convert_data_types(self, df: pd.DataFrame, category: str) -> pd.DataFrame:
        """
        Converte tipos de dados baseado na categoria
        
        Args:
            df: DataFrame
            category: Categoria dos dados
            
        Returns:
            DataFrame com tipos convertidos
        """
        try:
            for col in df.columns:
                if col.startswith('_'):
                    continue
                
                # Tentar converter datas
                if any(date_word in col.lower() for date_word in ['data', 'date', 'dt']):
                    df[col] = pd.to_datetime(df[col], errors='coerce')
                
                # Tentar converter números
                elif any(num_word in col.lower() for num_word in ['valor', 'montante', 'quantidade', 'qtd']):
                    df[col] = pd.to_numeric(df[col], errors='coerce')
                
                # Tentar converter CNPJ
                elif 'cnpj' in col.lower():
                    df[col] = df[col].astype(str).str.replace(r'[^\d]', '', regex=True)
                
                # Converter para string se não for possível converter
                else:
                    df[col] = df[col].astype(str)
            
            return df
            
        except Exception as e:
            self.logger.error(f"Erro ao converter tipos de dados: {e}")
            return df
    
    def _generate_table_name(self, filename: str, file_type: str) -> str:
        """Gera nome da tabela baseado no arquivo"""
        # Remover extensão
        base_name = filename.replace('.zip', '').replace('.ZIP', '')
        
        # Limpar nome
        table_name = base_name.lower().replace(' ', '_').replace('-', '_')
        
        # Adicionar prefixo baseado no tipo
        if 'cadastro' in table_name or 'inf_estatu' in table_name:
            table_name = f"cadastro_{table_name}"
        elif 'informe_diario' in table_name or 'inf_diario' in table_name:
            table_name = f"informe_diario_{table_name}"
        elif 'demonstracao' in table_name or 'inf_anual' in table_name:
            table_name = f"demonstracao_{table_name}"
        elif 'perfil_mensal' in table_name:
            table_name = f"perfil_mensal_{table_name}"
        
        # Garantir que nome seja válido para SQL
        table_name = ''.join(c for c in table_name if c.isalnum() or c == '_')
        
        return table_name
    
    def _save_to_database(self, df: pd.DataFrame, table_name: str, category: str) -> bool:
        """
        Salva DataFrame no banco de dados
        
        Args:
            df: DataFrame
            table_name: Nome da tabela
            category: Categoria dos dados
            
        Returns:
            True se sucesso, False caso contrário
        """
        try:
            # Obter configurações da tabela
            table_config = self._get_table_config(category, table_name)
            
            # Criar tabela se não existir
            if not self._table_exists(table_name):
                if not self.crud.create_table_from_dataframe(
                    table_name, df, 
                    primary_key=table_config.get('primary_key'),
                    indexes=table_config.get('indexes', [])
                ):
                    return False
            
            # Inserir dados
            if not self.crud.insert_dataframe(table_name, df, if_exists='append'):
                return False
            
            return True
            
        except Exception as e:
            self.logger.error(f"Erro ao salvar no banco: {e}")
            return False
    
    def _get_table_config(self, category: str, table_name: str) -> Dict[str, Any]:
        """Obtém configuração da tabela"""
        try:
            # Buscar na configuração
            for table_config in self.config['sql_tables'].get(category, []):
                if table_config['name'] in table_name:
                    return table_config
            
            # Configuração padrão
            return {
                'primary_key': 'id',
                'indexes': []
            }
            
        except Exception as e:
            self.logger.error(f"Erro ao obter configuração da tabela: {e}")
            return {'primary_key': 'id', 'indexes': []}
    
    def _table_exists(self, table_name: str) -> bool:
        """Verifica se tabela existe"""
        try:
            tables = self.crud.get_all_tables()
            return table_name in tables
        except Exception as e:
            self.logger.error(f"Erro ao verificar existência da tabela: {e}")
            return False
    
    def _save_processing_task_to_db(self, task_info: Dict[str, Any]):
        """Salva tarefa de processamento no banco"""
        try:
            insert_sql = """
            INSERT OR REPLACE INTO processing_control 
            (file_path, file_name, category, description, status, 
             start_time, end_time, error_message, records_processed, 
             tables_created, processing_time, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            """
            
            params = (
                task_info['file_path'], task_info['file_name'], task_info['category'],
                task_info['description'], task_info['status'],
                task_info['start_time'].isoformat() if task_info['start_time'] else None,
                task_info['end_time'].isoformat() if task_info['end_time'] else None,
                task_info['error_message'], task_info['records_processed'],
                json.dumps(task_info['tables_created']), task_info['processing_time']
            )
            
            self.crud.execute_query(insert_sql, params, return_df=False)
            
        except Exception as e:
            self.logger.error(f"Erro ao salvar tarefa de processamento no banco: {e}")
    
    def _save_processing_stats(self):
        """Salva estatísticas do processamento"""
        try:
            insert_sql = """
            INSERT INTO processing_stats 
            (session_id, total_files, processed_files, failed_files, 
             total_records_processed, tables_created, start_time, end_time)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """
            
            session_id = f"processing_session_{int(time.time())}"
            params = (
                session_id, self.stats['total_files'], 
                self.stats['processed_files'], self.stats['failed_files'],
                self.stats['total_records_processed'], self.stats['tables_created'],
                self.stats['start_time'].isoformat() if self.stats['start_time'] else None,
                self.stats['end_time'].isoformat() if self.stats['end_time'] else None
            )
            
            self.crud.execute_query(insert_sql, params, return_df=False)
            
        except Exception as e:
            self.logger.error(f"Erro ao salvar estatísticas: {e}")
    
    def _generate_processing_report(self):
        """Gera relatório final do processamento"""
        try:
            report = {
                'timestamp': datetime.now().isoformat(),
                'session_stats': self.stats,
                'completed_files': [
                    {
                        'file_name': task['file_name'],
                        'category': task['category'],
                        'records_processed': task['records_processed'],
                        'tables_created': task['tables_created'],
                        'processing_time': task['processing_time']
                    }
                    for task in self.completed_tasks
                ],
                'failed_files': [
                    {
                        'file_name': task['file_name'],
                        'category': task['category'],
                        'error': task['error_message']
                    }
                    for task in self.failed_tasks
                ]
            }
            
            # Salvar relatório
            report_path = self.data_dir / f"processing_report_{int(time.time())}.json"
            with open(report_path, 'w', encoding='utf-8') as f:
                json.dump(report, f, indent=2, ensure_ascii=False)
            
            self.logger.info(f"Relatório salvo em: {report_path}")
            
        except Exception as e:
            self.logger.error(f"Erro ao gerar relatório: {e}")
    
    def get_processing_status(self) -> Dict[str, Any]:
        """Retorna status atual do processamento"""
        return {
            'total_files': self.stats['total_files'],
            'processed_files': self.stats['processed_files'],
            'failed_files': self.stats['failed_files'],
            'in_progress': len([t for t in self.completed_tasks + self.failed_tasks if t['status'] == ProcessingStatus.PROCESSING.value]),
            'total_records_processed': self.stats['total_records_processed'],
            'tables_created': self.stats['tables_created'],
            'start_time': self.stats['start_time'].isoformat() if self.stats['start_time'] else None,
            'end_time': self.stats['end_time'].isoformat() if self.stats['end_time'] else None
        }
    
    def get_database_info(self) -> Dict[str, Any]:
        """Retorna informações sobre o banco de dados"""
        try:
            tables = self.crud.get_all_tables()
            
            table_info = {}
            total_records = 0
            
            for table in tables:
                info = self.crud.get_table_info(table)
                if info:
                    table_info[table] = info
                    total_records += info.get('row_count', 0)
            
            return {
                'total_tables': len(tables),
                'total_records': total_records,
                'tables': table_info,
                'database_size_mb': os.path.getsize(self.db_path) / (1024 * 1024) if os.path.exists(self.db_path) else 0
            }
            
        except Exception as e:
            self.logger.error(f"Erro ao obter informações do banco: {e}")
            return {}
    
    def __del__(self):
        """Destrutor para limpeza"""
        try:
            if hasattr(self, 'executor'):
                self.executor.shutdown(wait=True)
            if hasattr(self, 'crud'):
                self.crud.close_all_connections()
        except:
            pass

