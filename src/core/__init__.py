#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM Ultra Robusto - Core Package
Módulos principais do sistema CVM Ultra Robusto
"""

from .cvm_ultra_downloader import CVMUltraDownloader
from .cvm_data_processor import CVMDataProcessor

__all__ = [
    'CVMUltraDownloader',
    'CVMDataProcessor'
]

__version__ = '2.0.0'
__author__ = 'CVM Ultra Robusto Team'
__description__ = 'Sistema Ultra Robusto para Dados da CVM'

