#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM Ultra Downloader - Sistema de Download Ultra Robusto
Download automático de todas as bases da CVM com retry, validação e monitoramento
"""

import os
import sys
import requests
import zipfile
import pandas as pd
import logging
import yaml
import time
import hashlib
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple, Any
from pathlib import Path
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import queue
import shutil
from urllib.parse import urljoin, urlparse
import json
import sqlite3
from dataclasses import dataclass
from enum import Enum

# Adicionar src ao path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..'))
from utils.cvm_crud_utils import CVMCRUDUtils


class DownloadStatus(Enum):
    """Status possíveis para downloads"""
    PENDING = "pending"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    FAILED = "failed"
    VALIDATING = "validating"
    PROCESSING = "processing"


@dataclass
class DownloadTask:
    """Representa uma tarefa de download"""
    url: str
    local_path: str
    file_name: str
    category: str
    description: str
    status: DownloadStatus
    file_size: int = 0
    downloaded_size: int = 0
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    error_message: str = ""
    retry_count: int = 0
    max_retries: int = 5
    checksum: str = ""


class CVMUltraDownloader:
    """
    Sistema de download ultra robusto para bases da CVM
    """
    
    def __init__(self, config_path: str = "config/cvm_config.yaml"):
        """
        Inicializa o downloader
        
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
        
        # Criar diretórios necessários
        self._create_directories()
        
        # Pool de threads para downloads paralelos
        self.max_workers = self.config['download']['parallel_downloads']
        self.executor = ThreadPoolExecutor(max_workers=self.max_workers)
        
        # Fila de tarefas
        self.task_queue = queue.Queue()
        self.completed_tasks = []
        self.failed_tasks = []
        
        # Estatísticas
        self.stats = {
            'total_files': 0,
            'downloaded_files': 0,
            'failed_files': 0,
            'total_size_downloaded': 0,
            'start_time': None,
            'end_time': None
        }
        
        # Sessão HTTP com configurações robustas
        self.session = self._create_session()
        
        # Banco de dados para controle
        self.db_path = self.config['database']['path']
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
        logger = logging.getLogger('CVMUltraDownloader')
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
    
    def _create_directories(self):
        """Cria diretórios necessários"""
        directories = [self.data_dir, self.temp_dir, self.backup_dir]
        
        for directory in directories:
            directory.mkdir(parents=True, exist_ok=True)
            self.logger.info(f"Diretório criado/verificado: {directory}")
    
    def _create_session(self) -> requests.Session:
        """Cria sessão HTTP com configurações robustas"""
        session = requests.Session()
        
        # Configurações de timeout e retry
        session.timeout = self.config['download']['timeout']
        
        # Headers personalizados
        session.headers.update({
            'User-Agent': self.config['download']['user_agent'],
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'pt-BR,pt;q=0.9,en;q=0.8',
            'Accept-Encoding': 'gzip, deflate',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
        })
        
        return session
    
    def _init_database(self):
        """Inicializa banco de dados para controle de downloads"""
        try:
            with CVMCRUDUtils(self.db_path) as crud:
                # Tabela de controle de downloads
                create_table_sql = """
                CREATE TABLE IF NOT EXISTS download_control (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT NOT NULL,
                    local_path TEXT NOT NULL,
                    file_name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    description TEXT,
                    status TEXT NOT NULL,
                    file_size INTEGER DEFAULT 0,
                    downloaded_size INTEGER DEFAULT 0,
                    start_time TEXT,
                    end_time TEXT,
                    error_message TEXT,
                    retry_count INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 5,
                    checksum TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
                """
                crud.execute_query(create_table_sql, return_df=False)
                
                # Tabela de estatísticas
                create_stats_sql = """
                CREATE TABLE IF NOT EXISTS download_stats (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id TEXT NOT NULL,
                    total_files INTEGER DEFAULT 0,
                    downloaded_files INTEGER DEFAULT 0,
                    failed_files INTEGER DEFAULT 0,
                    total_size_downloaded INTEGER DEFAULT 0,
                    start_time TEXT,
                    end_time TEXT,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                )
                """
                crud.execute_query(create_stats_sql, return_df=False)
                
                self.logger.info("Banco de dados de controle inicializado")
                
        except Exception as e:
            self.logger.error(f"Erro ao inicializar banco de dados: {e}")
    
    def get_available_files(self) -> List[DownloadTask]:
        """
        Obtém lista de arquivos disponíveis para download
        
        Returns:
            Lista de tarefas de download
        """
        tasks = []
        base_url = self.config['cvm_endpoints']['base_url']
        
        # Processar cada categoria de endpoint
        for category, endpoints in self.config['cvm_endpoints'].items():
            if category == 'base_url':
                continue
                
            for endpoint in endpoints:
                try:
                    # Construir URL completa
                    full_url = urljoin(base_url, endpoint['url'])
                    
                    # Listar arquivos disponíveis
                    available_files = self._list_available_files(full_url, endpoint['file_pattern'])
                    
                    for file_info in available_files:
                        task = DownloadTask(
                            url=file_info['url'],
                            local_path=str(self.temp_dir / file_info['name']),
                            file_name=file_info['name'],
                            category=category,
                            description=endpoint['description'],
                            status=DownloadStatus.PENDING,
                            file_size=file_info.get('size', 0)
                        )
                        tasks.append(task)
                        
                except Exception as e:
                    self.logger.error(f"Erro ao processar endpoint {endpoint['name']}: {e}")
        
        self.stats['total_files'] = len(tasks)
        self.logger.info(f"Encontrados {len(tasks)} arquivos para download")
        
        return tasks
    
    def _list_available_files(self, base_url: str, pattern: str) -> List[Dict[str, Any]]:
        """
        Lista arquivos disponíveis em um diretório da CVM
        
        Args:
            base_url: URL base do diretório
            pattern: Padrão de arquivos (ex: "*.zip")
            
        Returns:
            Lista de informações dos arquivos
        """
        try:
            # Fazer requisição para listar diretório
            response = self.session.get(base_url, timeout=30)
            response.raise_for_status()
            
            # Parsear HTML para encontrar links
            from bs4 import BeautifulSoup
            soup = BeautifulSoup(response.content, 'html.parser')
            
            files = []
            for link in soup.find_all('a'):
                href = link.get('href')
                if href and self._matches_pattern(href, pattern):
                    file_url = urljoin(base_url, href)
                    
                    # Obter informações do arquivo
                    file_info = self._get_file_info(file_url)
                    files.append(file_info)
            
            return files
            
        except Exception as e:
            self.logger.error(f"Erro ao listar arquivos em {base_url}: {e}")
            return []
    
    def _matches_pattern(self, filename: str, pattern: str) -> bool:
        """Verifica se filename corresponde ao padrão"""
        import fnmatch
        return fnmatch.fnmatch(filename, pattern)
    
    def _get_file_info(self, file_url: str) -> Dict[str, Any]:
        """
        Obtém informações de um arquivo remoto
        
        Args:
            file_url: URL do arquivo
            
        Returns:
            Dicionário com informações do arquivo
        """
        try:
            # Fazer HEAD request para obter headers
            response = self.session.head(file_url, timeout=30)
            response.raise_for_status()
            
            return {
                'url': file_url,
                'name': os.path.basename(file_url),
                'size': int(response.headers.get('content-length', 0)),
                'last_modified': response.headers.get('last-modified', ''),
                'content_type': response.headers.get('content-type', '')
            }
            
        except Exception as e:
            self.logger.error(f"Erro ao obter informações do arquivo {file_url}: {e}")
            return {
                'url': file_url,
                'name': os.path.basename(file_url),
                'size': 0,
                'last_modified': '',
                'content_type': ''
            }
    
    def download_all(self, force_redownload: bool = False) -> Dict[str, Any]:
        """
        Download de todas as bases disponíveis
        
        Args:
            force_redownload: Se True, força redownload mesmo se arquivo existir
            
        Returns:
            Dicionário com resultados do download
        """
        self.logger.info("🚀 INICIANDO DOWNLOAD COMPLETO DE TODAS AS BASES")
        self.stats['start_time'] = datetime.now()
        
        try:
            # Obter lista de arquivos
            tasks = self.get_available_files()
            
            if not tasks:
                self.logger.warning("Nenhum arquivo encontrado para download")
                return {'status': 'no_files', 'message': 'Nenhum arquivo encontrado'}
            
            # Filtrar arquivos já existentes se não forçar redownload
            if not force_redownload:
                tasks = [task for task in tasks if not os.path.exists(task.local_path)]
                self.logger.info(f"Após filtro: {len(tasks)} arquivos para download")
            
            # Executar downloads em paralelo
            futures = []
            for task in tasks:
                future = self.executor.submit(self._download_file, task)
                futures.append((future, task))
            
            # Aguardar conclusão
            for future, task in futures:
                try:
                    result = future.result()
                    if result:
                        self.completed_tasks.append(task)
                        self.stats['downloaded_files'] += 1
                        self.stats['total_size_downloaded'] += task.file_size
                    else:
                        self.failed_tasks.append(task)
                        self.stats['failed_files'] += 1
                except Exception as e:
                    self.logger.error(f"Erro no download de {task.file_name}: {e}")
                    task.status = DownloadStatus.FAILED
                    task.error_message = str(e)
                    self.failed_tasks.append(task)
                    self.stats['failed_files'] += 1
            
            # Finalizar estatísticas
            self.stats['end_time'] = datetime.now()
            
            # Salvar estatísticas no banco
            self._save_download_stats()
            
            # Relatório final
            self._generate_download_report()
            
            return {
                'status': 'completed',
                'total_files': self.stats['total_files'],
                'downloaded_files': self.stats['downloaded_files'],
                'failed_files': self.stats['failed_files'],
                'total_size_mb': self.stats['total_size_downloaded'] / (1024 * 1024),
                'duration': str(self.stats['end_time'] - self.stats['start_time'])
            }
            
        except Exception as e:
            self.logger.error(f"Erro durante download completo: {e}")
            return {'status': 'error', 'message': str(e)}
    
    def _download_file(self, task: DownloadTask) -> bool:
        """
        Download de um arquivo específico
        
        Args:
            task: Tarefa de download
            
        Returns:
            True se sucesso, False caso contrário
        """
        task.status = DownloadStatus.DOWNLOADING
        task.start_time = datetime.now()
        
        try:
            self.logger.info(f"📥 Iniciando download: {task.file_name}")
            
            # Criar diretório se não existir
            os.makedirs(os.path.dirname(task.local_path), exist_ok=True)
            
            # Download com retry
            success = False
            for attempt in range(task.max_retries):
                try:
                    if self._download_with_progress(task):
                        success = True
                        break
                    else:
                        task.retry_count += 1
                        if attempt < task.max_retries - 1:
                            time.sleep(self.config['download']['retry_delay'])
                            
                except Exception as e:
                    task.retry_count += 1
                    task.error_message = str(e)
                    if attempt < task.max_retries - 1:
                        time.sleep(self.config['download']['retry_delay'])
            
            if success:
                # Validar arquivo
                if self._validate_downloaded_file(task):
                    task.status = DownloadStatus.COMPLETED
                    task.end_time = datetime.now()
                    
                    # Salvar no banco de controle
                    self._save_task_to_db(task)
                    
                    self.logger.info(f"✅ Download concluído: {task.file_name}")
                    return True
                else:
                    task.status = DownloadStatus.FAILED
                    task.error_message = "Falha na validação do arquivo"
                    self.logger.error(f"❌ Validação falhou: {task.file_name}")
                    return False
            else:
                task.status = DownloadStatus.FAILED
                task.end_time = datetime.now()
                self.logger.error(f"❌ Download falhou após {task.max_retries} tentativas: {task.file_name}")
                return False
                
        except Exception as e:
            task.status = DownloadStatus.FAILED
            task.error_message = str(e)
            task.end_time = datetime.now()
            self.logger.error(f"❌ Erro no download de {task.file_name}: {e}")
            return False
    
    def _download_with_progress(self, task: DownloadTask) -> bool:
        """
        Download com barra de progresso
        
        Args:
            task: Tarefa de download
            
        Returns:
            True se sucesso, False caso contrário
        """
        try:
            response = self.session.get(task.url, stream=True, timeout=30)
            response.raise_for_status()
            
            # Obter tamanho total
            total_size = int(response.headers.get('content-length', 0))
            if total_size > 0:
                task.file_size = total_size
            
            # Download em chunks
            downloaded_size = 0
            with open(task.local_path, 'wb') as f:
                for chunk in response.iter_content(chunk_size=self.config['download']['chunk_size']):
                    if chunk:
                        f.write(chunk)
                        downloaded_size += len(chunk)
                        task.downloaded_size = downloaded_size
                        
                        # Mostrar progresso
                        if total_size > 0:
                            progress = (downloaded_size / total_size) * 100
                            if downloaded_size % (1024 * 1024) == 0:  # A cada MB
                                self.logger.info(f"📊 {task.file_name}: {progress:.1f}% ({downloaded_size / (1024*1024):.1f}MB)")
            
            return True
            
        except Exception as e:
            self.logger.error(f"Erro no download de {task.file_name}: {e}")
            return False
    
    def _validate_downloaded_file(self, task: DownloadTask) -> bool:
        """
        Valida arquivo baixado
        
        Args:
            task: Tarefa de download
            
        Returns:
            True se válido, False caso contrário
        """
        try:
            # Verificar se arquivo existe
            if not os.path.exists(task.local_path):
                return False
            
            # Verificar tamanho
            file_size = os.path.getsize(task.local_path)
            if task.file_size > 0 and abs(file_size - task.file_size) > 1024:  # Tolerância de 1KB
                self.logger.warning(f"Tamanho do arquivo {task.file_name} não confere: esperado {task.file_size}, obtido {file_size}")
                return False
            
            # Verificar se é ZIP válido
            if task.file_name.endswith('.zip'):
                try:
                    with zipfile.ZipFile(task.local_path, 'r') as zip_file:
                        # Verificar integridade
                        if zip_file.testzip() is not None:
                            self.logger.error(f"Arquivo ZIP {task.file_name} corrompido")
                            return False
                        
                        # Listar conteúdo
                        file_list = zip_file.namelist()
                        if not file_list:
                            self.logger.error(f"Arquivo ZIP {task.file_name} vazio")
                            return False
                        
                        self.logger.info(f"ZIP {task.file_name} válido com {len(file_list)} arquivos")
                        
                except zipfile.BadZipFile:
                    self.logger.error(f"Arquivo {task.file_name} não é um ZIP válido")
                    return False
            
            # Calcular checksum
            task.checksum = self._calculate_checksum(task.local_path)
            
            return True
            
        except Exception as e:
            self.logger.error(f"Erro na validação de {task.file_name}: {e}")
            return False
    
    def _calculate_checksum(self, file_path: str) -> str:
        """Calcula checksum MD5 de um arquivo"""
        try:
            hash_md5 = hashlib.md5()
            with open(file_path, "rb") as f:
                for chunk in iter(lambda: f.read(4096), b""):
                    hash_md5.update(chunk)
            return hash_md5.hexdigest()
        except Exception as e:
            self.logger.error(f"Erro ao calcular checksum: {e}")
            return ""
    
    def _save_task_to_db(self, task: DownloadTask):
        """Salva tarefa no banco de dados"""
        try:
            with CVMCRUDUtils(self.db_path) as crud:
                insert_sql = """
                INSERT OR REPLACE INTO download_control 
                (url, local_path, file_name, category, description, status, 
                 file_size, downloaded_size, start_time, end_time, error_message, 
                 retry_count, max_retries, checksum, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                """
                
                params = (
                    task.url, task.local_path, task.file_name, task.category,
                    task.description, task.status.value, task.file_size,
                    task.downloaded_size, 
                    task.start_time.isoformat() if task.start_time else None,
                    task.end_time.isoformat() if task.end_time else None,
                    task.error_message, task.retry_count, task.max_retries,
                    task.checksum
                )
                
                crud.execute_query(insert_sql, params, return_df=False)
                
        except Exception as e:
            self.logger.error(f"Erro ao salvar tarefa no banco: {e}")
    
    def _save_download_stats(self):
        """Salva estatísticas da sessão de download"""
        try:
            with CVMCRUDUtils(self.db_path) as crud:
                insert_sql = """
                INSERT INTO download_stats 
                (session_id, total_files, downloaded_files, failed_files, 
                 total_size_downloaded, start_time, end_time)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """
                
                session_id = f"session_{int(time.time())}"
                params = (
                    session_id, self.stats['total_files'], 
                    self.stats['downloaded_files'], self.stats['failed_files'],
                    self.stats['total_size_downloaded'],
                    self.stats['start_time'].isoformat() if self.stats['start_time'] else None,
                    self.stats['end_time'].isoformat() if self.stats['end_time'] else None
                )
                
                crud.execute_query(insert_sql, params, return_df=False)
                
        except Exception as e:
            self.logger.error(f"Erro ao salvar estatísticas: {e}")
    
    def _generate_download_report(self):
        """Gera relatório final do download"""
        try:
            report = {
                'timestamp': datetime.now().isoformat(),
                'session_stats': self.stats,
                'completed_files': [
                    {
                        'file_name': task.file_name,
                        'category': task.category,
                        'size_mb': task.file_size / (1024 * 1024),
                        'duration': str(task.end_time - task.start_time) if task.end_time and task.start_time else 'N/A'
                    }
                    for task in self.completed_tasks
                ],
                'failed_files': [
                    {
                        'file_name': task.file_name,
                        'category': task.category,
                        'error': task.error_message,
                        'retry_count': task.retry_count
                    }
                    for task in self.failed_tasks
                ]
            }
            
            # Salvar relatório
            report_path = self.data_dir / f"download_report_{int(time.time())}.json"
            with open(report_path, 'w', encoding='utf-8') as f:
                json.dump(report, f, indent=2, ensure_ascii=False)
            
            self.logger.info(f"Relatório salvo em: {report_path}")
            
        except Exception as e:
            self.logger.error(f"Erro ao gerar relatório: {e}")
    
    def get_download_status(self) -> Dict[str, Any]:
        """Retorna status atual dos downloads"""
        return {
            'total_files': self.stats['total_files'],
            'downloaded_files': self.stats['downloaded_files'],
            'failed_files': self.stats['failed_files'],
            'in_progress': len([t for t in self.completed_tasks + self.failed_tasks if t.status == DownloadStatus.DOWNLOADING]),
            'total_size_mb': self.stats['total_size_downloaded'] / (1024 * 1024),
            'start_time': self.stats['start_time'].isoformat() if self.stats['start_time'] else None,
            'end_time': self.stats['end_time'].isoformat() if self.stats['end_time'] else None
        }
    
    def cleanup_temp_files(self):
        """Remove arquivos temporários"""
        try:
            if self.temp_dir.exists():
                shutil.rmtree(self.temp_dir)
                self.temp_dir.mkdir(parents=True, exist_ok=True)
                self.logger.info("Arquivos temporários removidos")
        except Exception as e:
            self.logger.error(f"Erro ao limpar arquivos temporários: {e}")
    
    def backup_database(self):
        """Cria backup do banco de dados"""
        try:
            if os.path.exists(self.db_path):
                backup_file = self.backup_dir / f"cvm_backup_{int(time.time())}.db"
                shutil.copy2(self.db_path, backup_file)
                self.logger.info(f"Backup criado: {backup_file}")
                
                # Limpar backups antigos
                self._cleanup_old_backups()
        except Exception as e:
            self.logger.error(f"Erro ao criar backup: {e}")
    
    def _cleanup_old_backups(self):
        """Remove backups antigos"""
        try:
            max_backups = self.config['database']['max_backup_files']
            backup_files = sorted(self.backup_dir.glob("cvm_backup_*.db"))
            
            if len(backup_files) > max_backups:
                files_to_remove = backup_files[:-max_backups]
                for file_path in files_to_remove:
                    file_path.unlink()
                    self.logger.info(f"Backup antigo removido: {file_path}")
        except Exception as e:
            self.logger.error(f"Erro ao limpar backups antigos: {e}")
    
    def __del__(self):
        """Destrutor para limpeza"""
        try:
            if hasattr(self, 'executor'):
                self.executor.shutdown(wait=True)
        except:
            pass

