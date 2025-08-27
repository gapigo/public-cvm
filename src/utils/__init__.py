#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM Ultra Robusto - Utils Package
Utilitários para o sistema CVM Ultra Robusto
"""

from .cvm_crud_utils import (
    CVMCRUDUtils,
    quick_query,
    quick_insert,
    get_table_schema
)

__all__ = [
    'CVMCRUDUtils',
    'quick_query',
    'quick_insert',
    'get_table_schema'
]

__version__ = '2.0.0'
__author__ = 'CVM Ultra Robusto Team'
__description__ = 'Sistema Ultra Robusto para Dados da CVM'
