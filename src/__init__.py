#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM Ultra Robusto - Sistema Completo
Sistema ultra robusto para download e processamento de dados da CVM

Este pacote fornece:
- Download automático de todas as bases da CVM
- Processamento robusto com validação
- Sistema CRUD completo com SQLite
- Conversão automática para DataFrames
- Interface CLI intuitiva
- Monitoramento e relatórios
"""

from .core import CVMUltraDownloader, CVMDataProcessor
from .utils import CVMCRUDUtils, quick_query, quick_insert, get_table_schema

__all__ = [
    'CVMUltraDownloader',
    'CVMDataProcessor', 
    'CVMCRUDUtils',
    'quick_query',
    'quick_insert',
    'get_table_schema'
]

__version__ = '2.0.0'
__author__ = 'CVM Ultra Robusto Team'
__description__ = 'Sistema Ultra Robusto para Dados da CVM'
__url__ = 'https://github.com/your-repo/cvm-ultra-robusto'

# Configurações padrão
DEFAULT_CONFIG = {
    'database': {
        'path': 'data/cvm_ultra_robusto.db',
        'backup_path': 'data/backups/',
        'max_backup_files': 10,
        'vacuum_after_operations': True
    },
    'download': {
        'timeout': 300,
        'max_retries': 5,
        'retry_delay': 10,
        'parallel_downloads': 3
    },
    'processing': {
        'batch_size': 10000,
        'max_workers': 4,
        'memory_limit_mb': 2048
    }
}

