#!/usr/bin/env python3
"""
CVM Ultra Robusto Downloader
Sistema que raspa TODAS as bases da CVM de forma robusta e eficiente

Funcionalidades:
- Download de todas as bases CVM (FI, FII, FP, FACFIF, FACFII)
- Processamento paralelo e otimizado
- Sistema de retry inteligente
- Monitoramento em tempo real
- Backup automático
- Logs estruturados
"""

import os
import sys
import time
import hashlib
import zipfile
import io
import json
import yaml
import sqlite3
import pandas as pd
import requests
import logging
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse
import warnings
warnings.filterwarnings('ignore')

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/cvm_ultra_robusto.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

@dataclass
class DownloadTask:
    """Representa uma tarefa de download"""
    url: str
    description: str
    category: str
    subcategory: str
    year: Optional[int] = None
    month: Optional[int] = None
    format: str = "zip"
    priority: int = 1

@dataclass
class DownloadResult:
    """Resultado de um download"""
    task: DownloadTask
    success: bool
    content: Optional[bytes] = None
    error: Optional[str] = None
    size_bytes: int = 0
    download_time: float = 0.0
    checksum: Optional[str] = None

class CVMUltraDownloader:
    """
    Sistema ultra robusto para download de todas as bases CVM
    """
    
    def __init__(self, config_path: str = "config/cvm_endpoints.yaml"):
        self.config_path = config_path
        self.config = self._load_config()
        self.session = self._create_session()
        self.db_path = self.config['database_config']['sqlite']['database_path']
        self.download_history = {}
        self.stats = {
            'total_downloads': 0,
            'successful_downloads': 0,
            'failed_downloads': 0,
            'total_bytes': 0,
            'start_time': datetime.now()
        }
        
        # Criar diretórios necessários
        self._create_directories()
        
        # Inicializar banco de dados
        self._setup_database()
        
        logger.info("🚀 CVM Ultra Robusto Downloader inicializado")
        
    def _load_config(self) -> Dict[str, Any]:
        """Carrega configuração do arquivo YAML"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                config = yaml.safe_load(f)
            logger.info(f"✅ Configuração carregada de {self.config_path}")
            return config
        except Exception as e:
            logger.error(f"❌ Erro ao carregar configuração: {e}")
            raise
    
    def _create_session(self) -> requests.Session:
        """Cria sessão HTTP com configurações otimizadas"""
        session = requests.Session()
        
        # Headers para evitar bloqueio
        user_agents = self.config['download_config']['user_agents']
        session.headers.update({
            'User-Agent': user_agents[0],
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'pt-BR,pt;q=0.9,en;q=0.8',
            'Accept-Encoding': 'gzip, deflate',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
        })
        
        # Configurações de timeout e retry
        session.timeout = self.config['download_config']['timeout']
        
        return session
    
    def _create_directories(self):
        """Cria diretórios necessários"""
        directories = ['logs', 'data', 'backups', 'temp']
        for directory in directories:
            Path(directory).mkdir(exist_ok=True)
        logger.info("✅ Diretórios criados")
    
    def _setup_database(self):
        """Configura banco de dados SQLite otimizado"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Tabela de controle de downloads
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS download_control (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT UNIQUE NOT NULL,
                description TEXT,
                category TEXT,
                subcategory TEXT,
                year INTEGER,
                month INTEGER,
                format TEXT,
                last_download TIMESTAMP,
                last_success TIMESTAMP,
                status TEXT DEFAULT 'pending',
                attempts INTEGER DEFAULT 0,
                max_attempts INTEGER DEFAULT 5,
                error_count INTEGER DEFAULT 0,
                success_count INTEGER DEFAULT 0,
                total_bytes BIGINT DEFAULT 0,
                avg_download_time REAL DEFAULT 0.0,
                checksum TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Tabela de histórico de downloads
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS download_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status TEXT NOT NULL,
                size_bytes BIGINT,
                download_time REAL,
                error_message TEXT,
                checksum TEXT,
                user_agent TEXT
            )
        ''')
        
        # Tabela de estatísticas
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS download_stats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                date DATE UNIQUE NOT NULL,
                total_downloads INTEGER DEFAULT 0,
                successful_downloads INTEGER DEFAULT 0,
                failed_downloads INTEGER DEFAULT 0,
                total_bytes BIGINT DEFAULT 0,
                avg_download_time REAL DEFAULT 0.0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Índices para performance
        indices = [
            "CREATE INDEX IF NOT EXISTS idx_download_control_url ON download_control(url)",
            "CREATE INDEX IF NOT EXISTS idx_download_control_status ON download_control(status)",
            "CREATE INDEX IF NOT EXISTS idx_download_control_category ON download_control(category)",
            "CREATE INDEX IF NOT EXISTS idx_download_history_url ON download_history(url)",
            "CREATE INDEX IF NOT EXISTS idx_download_history_timestamp ON download_history(timestamp)",
        ]
        
        for idx in indices:
            cursor.execute(idx)
        
        # Configurações de otimização
        optimizations = self.config['database_config']['optimizations']
        cursor.execute(f"PRAGMA journal_mode = {optimizations['pragma_journal_mode']}")
        cursor.execute(f"PRAGMA synchronous = {optimizations['pragma_synchronous']}")
        cursor.execute(f"PRAGMA cache_size = {optimizations['pragma_cache_size']}")
        cursor.execute(f"PRAGMA temp_store = {optimizations['pragma_temp_store']}")
        
        conn.commit()
        conn.close()
        logger.info("✅ Banco de dados configurado e otimizado")
    
    def _generate_download_tasks(self) -> List[DownloadTask]:
        """Gera lista completa de tarefas de download"""
        tasks = []
        
        # Fundos de Investimento
        fi_config = self.config['endpoints_fundos_investimento']
        base_url = self.config['cvm_base_urls']['fundos_investimento']
        
        # Cadastro
        for cadastro in fi_config['cadastro']:
            url = urljoin(base_url, cadastro['url'])
            tasks.append(DownloadTask(
                url=url,
                description=cadastro['description'],
                category='fundos_investimento',
                subcategory='cadastro',
                format=cadastro['format']
            ))
        
        # Informes Diários
        for informe in fi_config['informes_diarios']:
            if 'start_year' in informe:
                start_year = informe['start_year']
                end_year = informe.get('end_year', datetime.now().year)
                
                for year in range(start_year, end_year + 1):
                    if 'month:02d' in informe['url']:
                        # Arquivos mensais
                        for month in range(1, 13):
                            if year == datetime.now().year and month > datetime.now().month:
                                continue
                            url = urljoin(base_url, informe['url'].format(year=year, month=month))
                            tasks.append(DownloadTask(
                                url=url,
                                description=f"{informe['description']} - {year}/{month:02d}",
                                category='fundos_investimento',
                                subcategory='informes_diarios',
                                year=year,
                                month=month,
                                format=informe['format']
                            ))
                    else:
                        # Arquivos anuais
                        url = urljoin(base_url, informe['url'].format(year=year))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{informe['description']} - {year}",
                            category='fundos_investimento',
                            subcategory='informes_diarios',
                            year=year,
                            format=informe['format']
                        ))
        
        # Carteiras Detalhadas (CDA)
        for cda in fi_config['carteiras_detalhadas']:
            if 'start_year' in cda:
                start_year = cda['start_year']
                end_year = datetime.now().year
                
                for year in range(start_year, end_year + 1):
                    for month in range(1, 13):
                        if year == datetime.now().year and month > datetime.now().month:
                            continue
                        url = urljoin(base_url, cda['url'].format(year=year, month=month))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{cda['description']} - {year}/{month:02d}",
                            category='fundos_investimento',
                            subcategory='carteiras_detalhadas',
                            year=year,
                            month=month,
                            format=cda['format']
                        ))
        
        # Fundos Imobiliários (FII)
        fii_config = self.config['endpoints_fundos_imobiliarios']
        fii_base_url = self.config['cvm_base_urls']['fundos_imobiliarios']
        
        # Cadastro FII
        for cadastro in fii_config['cadastro']:
            url = urljoin(fii_base_url, cadastro['url'])
            tasks.append(DownloadTask(
                url=url,
                description=cadastro['description'],
                category='fundos_imobiliarios',
                subcategory='cadastro',
                format=cadastro['format']
            ))
        
        # Informes FII
        for informe in fii_config['informes']:
            if 'start_year' in informe:
                start_year = informe['start_year']
                end_year = datetime.now().year
                
                for year in range(start_year, end_year + 1):
                    for month in range(1, 13):
                        if year == datetime.now().year and month > datetime.now().month:
                            continue
                        url = urljoin(fii_base_url, informe['url'].format(year=year, month=month))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{informe['description']} - {year}/{month:02d}",
                            category='fundos_imobiliarios',
                            subcategory='informes',
                            year=year,
                            month=month,
                            format=informe['format']
                        ))
        
        # Carteiras FII
        for cda in fii_config['carteiras']:
            if 'start_year' in cda:
                start_year = cda['start_year']
                end_year = datetime.now().year
                
                for year in range(start_year, end_year + 1):
                    for month in range(1, 13):
                        if year == datetime.now().year and month > datetime.now().month:
                            continue
                        url = urljoin(fii_base_url, cda['url'].format(year=year, month=month))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{cda['description']} - {year}/{month:02d}",
                            category='fundos_imobiliarios',
                            subcategory='carteiras',
                            year=year,
                            month=month,
                            format=cda['format']
                        ))
        
        # Fundos de Previdência (FP)
        fp_config = self.config['endpoints_fundos_previdencia']
        fp_base_url = self.config['cvm_base_urls']['fundos_previdencia']
        
        # Cadastro FP
        for cadastro in fp_config['cadastro']:
            url = urljoin(fp_base_url, cadastro['url'])
            tasks.append(DownloadTask(
                url=url,
                description=cadastro['description'],
                category='fundos_previdencia',
                subcategory='cadastro',
                format=cadastro['format']
            ))
        
        # Informes FP
        for informe in fp_config['informes']:
            if 'start_year' in informe:
                start_year = informe['start_year']
                end_year = datetime.now().year
                
                for year in range(start_year, end_year + 1):
                    for month in range(1, 13):
                        if year == datetime.now().year and month > datetime.now().month:
                            continue
                        url = urljoin(fp_base_url, informe['url'].format(year=year, month=month))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{informe['description']} - {year}/{month:02d}",
                            category='fundos_previdencia',
                            subcategory='informes',
                            year=year,
                            month=month,
                            format=informe['format']
                        ))
        
        # FACFIF
        facfif_config = self.config['endpoints_facfif']
        facfif_base_url = self.config['cvm_base_urls']['facfif']
        
        # Cadastro FACFIF
        for cadastro in facfif_config['cadastro']:
            url = urljoin(facfif_base_url, cadastro['url'])
            tasks.append(DownloadTask(
                url=url,
                description=cadastro['description'],
                category='facfif',
                subcategory='cadastro',
                format=cadastro['format']
            ))
        
        # Informes FACFIF
        for informe in facfif_config['informes']:
            if 'start_year' in informe:
                start_year = informe['start_year']
                end_year = datetime.now().year
                
                for year in range(start_year, end_year + 1):
                    for month in range(1, 13):
                        if year == datetime.now().year and month > datetime.now().month:
                            continue
                        url = urljoin(facfif_base_url, informe['url'].format(year=year, month=month))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{informe['description']} - {year}/{month:02d}",
                            category='facfif',
                            subcategory='informes',
                            year=year,
                            month=month,
                            format=informe['format']
                        ))
        
        # FACFII
        facfii_config = self.config['endpoints_facfii']
        facfii_base_url = self.config['cvm_base_urls']['facfii']
        
        # Cadastro FACFII
        for cadastro in facfii_config['cadastro']:
            url = urljoin(facfii_base_url, cadastro['url'])
            tasks.append(DownloadTask(
                url=url,
                description=cadastro['description'],
                category='facfii',
                subcategory='cadastro',
                format=cadastro['format']
            ))
        
        # Informes FACFII
        for informe in facfii_config['informes']:
            if 'start_year' in informe:
                start_year = informe['start_year']
                end_year = datetime.now().year
                
                for year in range(start_year, end_year + 1):
                    for month in range(1, 13):
                        if year == datetime.now().year and month > datetime.now().month:
                            continue
                        url = urljoin(facfii_base_url, informe['url'].format(year=year, month=month))
                        tasks.append(DownloadTask(
                            url=url,
                            description=f"{informe['description']} - {year}/{month:02d}",
                            category='facfii',
                            subcategory='informes',
                            year=year,
                            month=month,
                            format=informe['format']
                        ))
        
        logger.info(f"📋 Geradas {len(tasks)} tarefas de download")
        return tasks
    
    def _download_single_file(self, task: DownloadTask) -> DownloadResult:
        """Download de um arquivo individual com retry inteligente"""
        start_time = time.time()
        max_retries = self.config['download_config']['max_retries']
        
        for attempt in range(max_retries):
            try:
                # Rotacionar User-Agent
                user_agents = self.config['download_config']['user_agents']
                user_agent = user_agents[attempt % len(user_agents)]
                self.session.headers['User-Agent'] = user_agent
                
                # Download com timeout
                response = self.session.get(
                    task.url, 
                    timeout=self.config['download_config']['timeout'],
                    stream=True
                )
                response.raise_for_status()
                
                # Download em chunks para otimizar memória
                content = b""
                chunk_size = self.config['download_config']['chunk_size']
                
                for chunk in response.iter_content(chunk_size=chunk_size):
                    if chunk:
                        content += chunk
                
                # Calcular checksum
                checksum = hashlib.md5(content).hexdigest()
                
                # Delay entre requests
                time.sleep(self.config['download_config']['delay_between_requests'])
                
                download_time = time.time() - start_time
                
                logger.info(f"✅ Download bem-sucedido: {task.description} ({len(content):,} bytes em {download_time:.2f}s)")
                
                return DownloadResult(
                    task=task,
                    success=True,
                    content=content,
                    size_bytes=len(content),
                    download_time=download_time,
                    checksum=checksum
                )
                
            except Exception as e:
                error_msg = f"Tentativa {attempt + 1}/{max_retries} falhou: {str(e)}"
                logger.warning(f"⚠️ {error_msg}")
                
                if attempt < max_retries - 1:
                    # Backoff exponencial
                    delay = self.config['download_config']['delay_on_error'] * (2 ** attempt)
                    time.sleep(delay)
                else:
                    download_time = time.time() - start_time
                    logger.error(f"❌ Download falhou definitivamente: {task.description} - {str(e)}")
                    
                    return DownloadResult(
                        task=task,
                        success=False,
                        error=str(e),
                        download_time=download_time
                    )
        
        # Nunca deve chegar aqui
        return DownloadResult(
            task=task,
            success=False,
            error="Erro desconhecido"
        )
    
    def _process_download_result(self, result: DownloadResult):
        """Processa resultado de download e salva no banco"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            # Atualizar tabela de controle
            cursor.execute('''
                INSERT OR REPLACE INTO download_control 
                (url, description, category, subcategory, year, month, format, 
                 last_download, last_success, status, attempts, success_count, 
                 total_bytes, avg_download_time, checksum, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                result.task.url,
                result.task.description,
                result.task.category,
                result.task.subcategory,
                result.task.year,
                result.task.month,
                result.task.format,
                datetime.now(),
                datetime.now() if result.success else None,
                'success' if result.success else 'failed',
                1,
                1 if result.success else 0,
                result.size_bytes,
                result.download_time,
                result.checksum,
                datetime.now()
            ))
            
            # Inserir no histórico
            cursor.execute('''
                INSERT INTO download_history 
                (url, status, size_bytes, download_time, error_message, checksum, user_agent)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (
                result.task.url,
                'success' if result.success else 'failed',
                result.size_bytes,
                result.download_time,
                result.error,
                result.checksum,
                self.session.headers.get('User-Agent', '')
            ))
            
            conn.commit()
            
        except Exception as e:
            logger.error(f"❌ Erro ao processar resultado: {e}")
            conn.rollback()
        finally:
            conn.close()
    
    def _update_stats(self, result: DownloadResult):
        """Atualiza estatísticas de download"""
        self.stats['total_downloads'] += 1
        
        if result.success:
            self.stats['successful_downloads'] += 1
            self.stats['total_bytes'] += result.size_bytes
        else:
            self.stats['failed_downloads'] += 1
    
    def download_all(self, max_workers: Optional[int] = None) -> Dict[str, Any]:
        """Executa download de todas as bases CVM"""
        logger.info("🚀 INICIANDO DOWNLOAD COMPLETO DE TODAS AS BASES CVM")
        
        # Gerar tarefas
        tasks = self._generate_download_tasks()
        
        # Filtrar tarefas já baixadas com sucesso
        tasks = self._filter_existing_tasks(tasks)
        
        if not tasks:
            logger.info("✅ Todas as bases já foram baixadas com sucesso!")
            return self._get_final_stats()
        
        logger.info(f"📥 Iniciando download de {len(tasks)} arquivos...")
        
        # Configurar workers
        if max_workers is None:
            max_workers = self.config['download_config']['max_concurrent_downloads']
        
        # Executar downloads em paralelo
        results = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submeter todas as tarefas
            future_to_task = {executor.submit(self._download_single_file, task): task for task in tasks}
            
            # Processar resultados conforme completam
            for future in as_completed(future_to_task):
                result = future.result()
                results.append(result)
                
                # Processar resultado
                self._process_download_result(result)
                self._update_stats(result)
                
                # Log de progresso
                progress = len(results) / len(tasks) * 100
                logger.info(f"📊 Progresso: {progress:.1f}% ({len(results)}/{len(tasks)})")
                
                # Salvar arquivo se download foi bem-sucedido
                if result.success and result.content:
                    self._save_file(result)
        
        # Estatísticas finais
        final_stats = self._get_final_stats()
        
        logger.info("🎉 DOWNLOAD COMPLETO FINALIZADO!")
        logger.info(f"📊 Estatísticas finais: {final_stats}")
        
        return final_stats
    
    def _filter_existing_tasks(self, tasks: List[DownloadTask]) -> List[DownloadTask]:
        """Filtra tarefas já baixadas com sucesso"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        filtered_tasks = []
        
        for task in tasks:
            cursor.execute('''
                SELECT status, checksum FROM download_control 
                WHERE url = ? AND status = 'success'
            ''', (task.url,))
            
            result = cursor.fetchone()
            
            if not result:
                filtered_tasks.append(task)
            else:
                logger.info(f"⏭️ Pulando {task.description} (já baixado)")
        
        conn.close()
        return filtered_tasks
    
    def _save_file(self, result: DownloadResult):
        """Salva arquivo baixado no sistema de arquivos"""
        try:
            # Criar diretório de destino
            category_dir = Path(f"data/{result.task.category}")
            category_dir.mkdir(parents=True, exist_ok=True)
            
            # Nome do arquivo baseado na URL
            filename = os.path.basename(urlparse(result.task.url).path)
            if not filename:
                filename = f"{result.task.category}_{result.task.subcategory}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.{result.task.format}"
            
            file_path = category_dir / filename
            
            # Salvar arquivo
            with open(file_path, 'wb') as f:
                f.write(result.content)
            
            logger.info(f"💾 Arquivo salvo: {file_path}")
            
        except Exception as e:
            logger.error(f"❌ Erro ao salvar arquivo: {e}")
    
    def _get_final_stats(self) -> Dict[str, Any]:
        """Retorna estatísticas finais do download"""
        end_time = datetime.now()
        duration = (end_time - self.stats['start_time']).total_seconds()
        
        stats = {
            'total_downloads': self.stats['total_downloads'],
            'successful_downloads': self.stats['successful_downloads'],
            'failed_downloads': self.stats['failed_downloads'],
            'success_rate': (self.stats['successful_downloads'] / max(self.stats['total_downloads'], 1)) * 100,
            'total_bytes': self.stats['total_bytes'],
            'total_gb': self.stats['total_bytes'] / (1024**3),
            'duration_seconds': duration,
            'duration_hours': duration / 3600,
            'start_time': self.stats['start_time'].isoformat(),
            'end_time': end_time.isoformat()
        }
        
        return stats
    
    def get_status(self) -> Dict[str, Any]:
        """Retorna status atual do sistema"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            # Estatísticas por categoria
            cursor.execute('''
                SELECT category, COUNT(*) as total, 
                       SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) as success,
                       SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed
                FROM download_control 
                GROUP BY category
            ''')
            
            category_stats = {}
            for row in cursor.fetchall():
                category_stats[row[0]] = {
                    'total': row[1],
                    'success': row[2],
                    'failed': row[3],
                    'success_rate': (row[2] / max(row[1], 1)) * 100
                }
            
            # Estatísticas gerais
            cursor.execute('SELECT COUNT(*) FROM download_control')
            total_files = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(*) FROM download_control WHERE status = "success"')
            successful_files = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(*) FROM download_control WHERE status = "failed"')
            failed_files = cursor.fetchone()[0]
            
            # Tamanho total dos arquivos
            cursor.execute('SELECT SUM(total_bytes) FROM download_control WHERE status = "success"')
            total_size = cursor.fetchone()[0] or 0
            
            status = {
                'total_files': total_files,
                'successful_files': successful_files,
                'failed_files': failed_files,
                'success_rate': (successful_files / max(total_files, 1)) * 100,
                'total_size_bytes': total_size,
                'total_size_gb': total_size / (1024**3),
                'category_stats': category_stats,
                'last_update': datetime.now().isoformat()
            }
            
            return status
            
        finally:
            conn.close()
    
    def cleanup_temp_files(self):
        """Remove arquivos temporários"""
        temp_dir = Path("temp")
        if temp_dir.exists():
            for file in temp_dir.glob("*"):
                try:
                    file.unlink()
                    logger.info(f"🗑️ Arquivo temporário removido: {file}")
                except Exception as e:
                    logger.warning(f"⚠️ Erro ao remover arquivo temporário {file}: {e}")
    
    def backup_database(self):
        """Cria backup do banco de dados"""
        try:
            backup_dir = Path("backups")
            backup_dir.mkdir(exist_ok=True)
            
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            backup_path = backup_dir / f"cvm_backup_{timestamp}.db"
            
            # Copiar banco
            import shutil
            shutil.copy2(self.db_path, backup_path)
            
            logger.info(f"💾 Backup criado: {backup_path}")
            
            # Limpar backups antigos
            self._cleanup_old_backups()
            
        except Exception as e:
            logger.error(f"❌ Erro ao criar backup: {e}")
    
    def _cleanup_old_backups(self):
        """Remove backups antigos baseado na configuração"""
        try:
            backup_dir = Path("backups")
            keep_versions = self.config['database_config']['backup']['keep_versions']
            
            # Listar backups ordenados por data
            backup_files = sorted(
                backup_dir.glob("cvm_backup_*.db"),
                key=lambda x: x.stat().st_mtime,
                reverse=True
            )
            
            # Remover backups antigos
            for backup_file in backup_files[keep_versions:]:
                backup_file.unlink()
                logger.info(f"🗑️ Backup antigo removido: {backup_file}")
                
        except Exception as e:
            logger.warning(f"⚠️ Erro ao limpar backups antigos: {e}")

if __name__ == "__main__":
    # Exemplo de uso
    downloader = CVMUltraDownloader()
    
    # Executar download completo
    stats = downloader.download_all()
    
    # Mostrar status
    status = downloader.get_status()
    print(f"Status: {json.dumps(status, indent=2)}")
    
    # Backup
    downloader.backup_database()
    
    # Limpeza
    downloader.cleanup_temp_files()

