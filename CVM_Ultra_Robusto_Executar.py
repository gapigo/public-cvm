#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM Ultra Robusto - Sistema Completo de Download e Processamento
Sistema ultra robusto para download e processamento de TODAS as bases da CVM

Este arquivo pode ser executado diretamente para testar o sistema.
"""

import sys
import os
import pandas as pd
import sqlite3
import yaml
import logging
from datetime import datetime
import time

def main():
    """Função principal do sistema CVM Ultra Robusto"""
    
    print("🚀 CVM Ultra Robusto - Sistema Completo")
    print("=" * 50)
    
    # Configurar logging
    logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
    logger = logging.getLogger(__name__)
    
    # Verificar estrutura de diretórios
    print("\n🔍 Verificando estrutura de diretórios...")
    diretorios_necessarios = ['src/core', 'config', 'data', 'logs']
    for diretorio in diretorios_necessarios:
        if os.path.exists(diretorio):
            print(f"✅ {diretorio}")
        else:
            print(f"❌ {diretorio} - CRIANDO...")
            os.makedirs(diretorio, exist_ok=True)
    
    # Adicionar src ao path
    sys.path.append('src')
    
    # Carregar configuração
    print("\n📋 Carregando configuração...")
    try:
        with open('config/cvm_endpoints.yaml', 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        print(f"✅ Configuração carregada! Bases: {len(config.get('cvm_base_urls', {}))}")
    except Exception as e:
        print(f"❌ Erro ao carregar configuração: {e}")
        return
    
    # Importar módulos
    print("\n📦 Importando módulos...")
    try:
        from core.cvm_ultra_downloader import CVMUltraDownloader
        from core.cvm_data_processor import CVMDataProcessor
        
        downloader = CVMUltraDownloader()
        processor = CVMDataProcessor()
        
        print("✅ Módulos carregados com sucesso!")
        
    except Exception as e:
        print(f"❌ Erro ao importar módulos: {e}")
        print("🔧 Verifique se os arquivos src/core/ existem")
        return
    
    # Menu principal
    while True:
        print("\n" + "=" * 50)
        print("🎯 MENU PRINCIPAL - CVM ULTRA ROBUSTO")
        print("=" * 50)
        print("1. 📊 Status do Sistema")
        print("2. 🚀 Download Completo (TODAS as bases)")
        print("3. 🔄 Processamento Completo")
        print("4. 💾 Backup e Limpeza")
        print("5. 📈 Análise Rápida dos Dados")
        print("6. 🛠️  Verificar Espaço em Disco")
        print("0. ❌ Sair")
        
        opcao = input("\nEscolha uma opção: ").strip()
        
        if opcao == "1":
            status_sistema(processor)
            
        elif opcao == "2":
            print("\n⚠️  ATENÇÃO: Download completo pode levar várias horas!")
            confirmacao = input("Deseja continuar? (s/N): ").strip().lower()
            if confirmacao in ['s', 'sim', 'y', 'yes']:
                download_completo(downloader)
            else:
                print("❌ Download cancelado")
                
        elif opcao == "3":
            print("\n🔄 Iniciando processamento completo...")
            processar_completo(processor)
            
        elif opcao == "4":
            print("\n💾 Executando backup e limpeza...")
            manutencao(downloader)
            
        elif opcao == "5":
            print("\n📈 Análise rápida dos dados...")
            analise_rapida(processor)
            
        elif opcao == "6":
            verificar_espaco_disco()
            
        elif opcao == "0":
            print("\n👋 Sistema encerrado. Até logo!")
            break
            
        else:
            print("❌ Opção inválida!")

def status_sistema(processor):
    """Verifica o status atual do sistema"""
    try:
        conn = sqlite3.connect('data/cvm_ultra_robusto.db')
        cursor = conn.cursor()
        
        # Verificar tabelas
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tabelas = [row[0] for row in cursor.fetchall()]
        
        print("\n📊 STATUS DO SISTEMA:")
        print("-" * 30)
        
        if not tabelas:
            print("❌ Nenhuma tabela encontrada - Sistema não inicializado")
            return
            
        for tabela in sorted(tabelas):
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {tabela}")
                count = cursor.fetchone()[0]
                print(f"  - {tabela}: {count:,} registros")
            except:
                print(f"  - {tabela}: Erro ao contar")
        
        # Verificar arquivos
        arquivos_data = [f for f in os.listdir('data') if f.endswith(('.zip', '.csv'))]
        print(f"\n📁 Arquivos na pasta data: {len(arquivos_data)}")
        
        conn.close()
        
    except Exception as e:
        print(f"❌ Erro ao verificar status: {e}")

def download_completo(downloader):
    """Executa download completo de todas as bases"""
    try:
        print("\n🚀 INICIANDO DOWNLOAD COMPLETO...")
        print("⚠️  Este processo pode levar várias horas!")
        
        inicio = time.time()
        resultado = downloader.download_all()
        fim = time.time()
        
        print(f"\n✅ DOWNLOAD CONCLUÍDO!")
        print(f"⏱️  Tempo total: {(fim - inicio)/3600:.2f} horas")
        print(f"📊 Resultado: {resultado}")
        
    except Exception as e:
        print(f"❌ Erro durante download: {e}")

def processar_completo(processor):
    """Processa todos os arquivos baixados"""
    try:
        print("\n🔄 INICIANDO PROCESSAMENTO...")
        
        inicio = time.time()
        resultado = processor.process_all_files()
        fim = time.time()
        
        print(f"\n✅ PROCESSAMENTO CONCLUÍDO!")
        print(f"⏱️  Tempo total: {(fim - inicio)/60:.2f} minutos")
        print(f"📊 Resultado: {resultado}")
        
    except Exception as e:
        print(f"❌ Erro durante processamento: {e}")

def manutencao(downloader):
    """Executa backup e limpeza"""
    try:
        print("\n💾 Executando backup...")
        downloader.backup_database()
        print("✅ Backup concluído!")
        
        print("\n🧹 Executando limpeza...")
        downloader.cleanup_temp_files()
        print("✅ Limpeza concluída!")
        
    except Exception as e:
        print(f"❌ Erro na manutenção: {e}")

def analise_rapida(processor):
    """Executa análise rápida dos dados"""
    try:
        conn = sqlite3.connect('data/cvm_ultra_robusto.db')
        cursor = conn.cursor()
        
        # Contar registros por categoria
        categorias = ['fi_', 'fii_', 'fp_', 'facfif_', 'facfii_']
        
        print("\n📈 ANÁLISE RÁPIDA DOS DADOS:")
        print("-" * 40)
        
        for categoria in categorias:
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE ?", (f'{categoria}%',))
            tabelas_cat = cursor.fetchall()
            
            if tabelas_cat:
                total_registros = 0
                for tabela in tabelas_cat:
                    try:
                        cursor.execute(f"SELECT COUNT(*) FROM {tabela[0]}")
                        count = cursor.fetchone()[0]
                        total_registros += count
                    except:
                        pass
                
                print(f"  {categoria.upper().replace('_', ' ')}: {total_registros:,} registros")
        
        conn.close()
        
    except Exception as e:
        print(f"❌ Erro na análise: {e}")

def verificar_espaco_disco():
    """Verifica espaço em disco"""
    try:
        import shutil
        total, used, free = shutil.disk_usage('.')
        
        print("\n💾 ESPAÇO EM DISCO:")
        print("-" * 20)
        print(f"  Total: {total // (1024**3):.1f} GB")
        print(f"  Usado: {used // (1024**3):.1f} GB")
        print(f"  Livre: {free // (1024**3):.1f} GB")
        print(f"  Percentual usado: {(used/total)*100:.1f}%")
        
        if free < 10 * (1024**3):  # Menos de 10GB
            print("⚠️  ATENÇÃO: Pouco espaço em disco!")
        
    except Exception as e:
        print(f"❌ Erro ao verificar disco: {e}")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️  Sistema interrompido pelo usuário")
    except Exception as e:
        print(f"\n❌ Erro fatal: {e}")
        sys.exit(1)

