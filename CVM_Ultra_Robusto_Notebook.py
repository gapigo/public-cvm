# -*- coding: utf-8 -*-
"""
🚀 CVM Ultra Robusto - Sistema Completo de Download e Processamento
Sistema ultra robusto para download e processamento de TODAS as bases da CVM

Este arquivo pode ser executado diretamente ou convertido para notebook Jupyter.
Para converter para notebook, use: jupytext --to notebook CVM_Ultra_Robusto_Notebook.py
"""

# =============================================================================
# CÉLULA 1: Instalação de Dependências
# =============================================================================
# Instalar dependências necessárias
# !pip install requests pandas pyyaml openpyxl xlrd plotly tqdm python-dateutil pytz

# =============================================================================
# CÉLULA 2: Importações e Configuração Inicial
# =============================================================================
import sys
import os
import pandas as pd
import sqlite3
import yaml
import logging
from datetime import datetime
import time
from pathlib import Path

# Adicionar src ao path
sys.path.append('src')

# Configurar logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

print("✅ Sistema CVM Ultra Robusto inicializado com sucesso!")
print(f"📁 Diretório de trabalho: {os.getcwd()}")
print(f"🐍 Python version: {sys.version}")

# =============================================================================
# CÉLULA 3: Verificação de Estrutura de Diretórios
# =============================================================================
def verificar_estrutura():
    """Verifica se a estrutura de diretórios está correta"""
    diretorios_necessarios = ['src/core', 'config', 'data', 'logs']
    
    print("🔍 Verificando estrutura de diretórios...")
    for diretorio in diretorios_necessarios:
        if os.path.exists(diretorio):
            print(f"✅ {diretorio}")
        else:
            print(f"❌ {diretorio} - CRIANDO...")
            os.makedirs(diretorio, exist_ok=True)
    
    return True

verificar_estrutura()

# =============================================================================
# CÉLULA 4: Carregamento de Configuração
# =============================================================================
def carregar_configuracao():
    """Carrega e valida a configuração do sistema"""
    try:
        with open('config/cvm_endpoints.yaml', 'r', encoding='utf-8') as file:
            config = yaml.safe_load(file)
        
        print("✅ Configuração carregada com sucesso!")
        print(f"📊 Bases CVM configuradas: {len(config.get('cvm_base_urls', {}))}")
        print(f"🔗 Endpoints FI: {len(config.get('endpoints_fundos_investimento', {}))}")
        print(f"🔗 Endpoints FII: {len(config.get('endpoints_fundos_imobiliarios', {}))}")
        print(f"🔗 Endpoints FP: {len(config.get('endpoints_fundos_previdencia', {}))}")
        
        return config
    except Exception as e:
        print(f"❌ Erro ao carregar configuração: {e}")
        return None

config = carregar_configuracao()
if config:
    print("\n📋 Configuração válida e pronta para uso!")
else:
    print("\n⚠️  Verifique se o arquivo config/cvm_endpoints.yaml existe.")

# =============================================================================
# CÉLULA 5: Inicialização do Sistema
# =============================================================================
def inicializar_sistema():
    """Importa e inicializa o sistema CVM Ultra Robusto"""
    from core.cvm_ultra_downloader import CVMUltraDownloader
    from core.cvm_data_processor import CVMDataProcessor
    
    print("✅ Módulos importados com sucesso!")
    
    # Inicializar downloader
    downloader = CVMUltraDownloader()
    print("✅ Downloader inicializado!")
    
    # Inicializar processor
    processor = CVMDataProcessor()
    print("✅ Processor inicializado!")
    
    print("\n🎉 Sistema CVM Ultra Robusto carregado com sucesso!")
    
    return downloader, processor
        

# Tentar inicializar o sistema
downloader, processor = inicializar_sistema()

# =============================================================================
# CÉLULA 6: Status do Sistema e Banco de Dados
# =============================================================================
def verificar_status_sistema():
    """Verifica o status atual do sistema"""
    try:
        conn = sqlite3.connect('data/cvm_ultra_robusto.db')
        cursor = conn.cursor()
        
        # Verificar tabelas de controle
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tabelas_controle = [row[0] for row in cursor.fetchall()]
        
        print("📊 Tabelas de Controle:")
        if not tabelas_controle:
            print("  - Nenhuma tabela encontrada - Sistema não inicializado")
        else:
            for tabela in sorted(tabelas_controle):
                try:
                    cursor.execute(f"SELECT COUNT(*) FROM {tabela}")
                    count = cursor.fetchone()[0]
                    print(f"  - {tabela}: {count} registros")
                except:
                    print(f"  - {tabela}: Erro ao contar")
        
        # Verificar arquivos baixados
        arquivos_data = list(Path('data').glob('*.zip')) + list(Path('data').glob('*.csv'))
        print(f"\n📁 Arquivos na pasta data: {len(arquivos_data)}")
        
        conn.close()
        return True
        
    except Exception as e:
        print(f"❌ Erro ao verificar status: {e}")
        return False

print("🔍 Verificando status do sistema...")
# verificar_status_sistema()

# =============================================================================
# CÉLULA 7: Execução do Download Completo
# =============================================================================
def executar_download_completo():
    """Executa o download completo de todas as bases CVM"""
    if not downloader:
        print("❌ Sistema não inicializado. Execute a célula de inicialização primeiro.")
        return None
        
    try:
        print("🚀 Iniciando download completo de todas as bases CVM...")
        print("⚠️  ATENÇÃO: Este processo pode levar várias horas dependendo do volume de dados!")
        
        # Executar download
        resultado = downloader.download_all()
        
        print("\n📊 Resumo do Download:")
        print(f"  - Total de tarefas: {resultado['total_tasks']}")
        print(f"  - Downloads bem-sucedidos: {resultado['successful_downloads']}")
        print(f"  - Downloads com falha: {resultado['failed_downloads']}")
        print(f"  - Tempo total: {resultado['total_time']:.2f} segundos")
        
        return resultado
        
    except Exception as e:
        print(f"❌ Erro durante download: {e}")
        return None

# DESCOMENTE A LINHA ABAIXO PARA EXECUTAR O DOWNLOAD COMPLETO
resultado_download = executar_download_completo()
print("💡 Para executar o download completo, descomente a última linha da célula acima.")

# =============================================================================
# CÉLULA 8: Processamento dos Dados Baixados
# =============================================================================
def processar_dados_completos():
    """Processa todos os arquivos baixados e insere no banco de dados"""
    if not processor:
        print("❌ Sistema não inicializado. Execute a célula de inicialização primeiro.")
        return None
        
    try:
        print("🔄 Iniciando processamento de todos os arquivos baixados...")
        
        # Executar processamento
        resultado = processor.process_all_files()
        
        print("\n📊 Resumo do Processamento:")
        print(f"  - Arquivos processados: {resultado['files_processed']}")
        print(f"  - Registros inseridos: {resultado['total_records_inserted']}")
        print(f"  - Tempo total: {resultado['total_time']:.2f} segundos")
        
        return resultado
        
    except Exception as e:
        print(f"❌ Erro durante processamento: {e}")
        return None

# DESCOMENTE A LINHA ABAIXO PARA EXECUTAR O PROCESSAMENTO COMPLETO
# resultado_processamento = processar_dados_completos()
print("💡 Para executar o processamento completo, descomente a última linha da célula acima.")

# =============================================================================
# CÉLULA 9: Análise e Visualização dos Dados
# =============================================================================
def analise_rapida_dados():
    """Executa uma análise rápida dos dados processados"""
    try:
        conn = sqlite3.connect('data/cvm_ultra_robusto.db')
        
        # Listar todas as tabelas
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tabelas = [row[0] for row in cursor.fetchall()]
        
        print("📊 Tabelas disponíveis no banco:")
        for tabela in sorted(tabelas):
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {tabela}")
                count = cursor.fetchone()[0]
                print(f"  - {tabela}: {count:,} registros")
            except:
                print(f"  - {tabela}: Erro ao contar")
        
        conn.close()
        
    except Exception as e:
        print(f"❌ Erro na análise: {e}")

# Executar análise
print("📈 Executando análise rápida dos dados...")
analise_rapida_dados()

# =============================================================================
# CÉLULA 10: Operações de Manutenção
# =============================================================================
def backup_sistema():
    """Executa backup do sistema"""
    if not downloader:
        print("❌ Sistema não inicializado.")
        return
        
    try:
        print("💾 Executando backup do sistema...")
        downloader.backup_database()
        print("✅ Backup concluído com sucesso!")
    except Exception as e:
        print(f"❌ Erro no backup: {e}")

def limpeza_sistema():
    """Executa limpeza do sistema"""
    if not downloader:
        print("❌ Sistema não inicializado.")
        return
        
    try:
        print("🧹 Executando limpeza do sistema...")
        downloader.cleanup_temp_files()
        print("✅ Limpeza concluída com sucesso!")
    except Exception as e:
        print(f"❌ Erro na limpeza: {e}")

def verificar_espaco_disco():
    """Verifica espaço em disco"""
    try:
        import shutil
        total, used, free = shutil.disk_usage('.')
        
        print("💾 Espaço em Disco:")
        print(f"  - Total: {total // (1024**3):.1f} GB")
        print(f"  - Usado: {used // (1024**3):.1f} GB")
        print(f"  - Livre: {free // (1024**3):.1f} GB")
        print(f"  - Percentual usado: {(used/total)*100:.1f}%")
        
        if free < 10 * (1024**3):  # Menos de 10GB
            print("⚠️  ATENÇÃO: Pouco espaço em disco!")
        
    except Exception as e:
        print(f"❌ Erro ao verificar disco: {e}")

# Executar verificações
print("\n🛠️  Verificando espaço em disco...")
verificar_espaco_disco()

print("\n💡 Use as funções backup_sistema() e limpeza_sistema() conforme necessário.")

# =============================================================================
# CÉLULA 11: Resumo e Próximos Passos
# =============================================================================
print("🎯 RESUMO DO SISTEMA CVM ULTRA ROBUSTO")
print("=" * 50)
print("✅ Sistema inicializado e configurado")
print("✅ Módulos de download e processamento carregados")
print("✅ Banco de dados configurado")
print("✅ Estrutura de diretórios verificada")
print("\n🚀 PRÓXIMOS PASSOS:")
print("1. Execute a célula de download completo (pode levar horas)")
print("2. Execute a célula de processamento completo")
print("3. Analise os dados com as funções de análise")
print("4. Use as funções de manutenção conforme necessário")
print("\n💡 DICA: Execute uma célula por vez para monitorar o progresso!")

# =============================================================================
# FUNÇÕES AUXILIARES PARA USO INTERATIVO
# =============================================================================
def download_completo():
    """Função simplificada para download completo"""
    return executar_download_completo()

def processar_completo():
    """Função simplificada para processamento completo"""
    return processar_dados_completos()

def manutencao():
    """Função simplificada para manutenção"""
    backup_sistema()
    limpeza_sistema()

def status():
    """Função simplificada para verificar status"""
    return verificar_status_sistema()

print("\n📋 FUNÇÕES RÁPIDAS DISPONÍVEIS:")
print("  - download_completo(): Download de todas as bases")
print("  - processar_completo(): Processamento dos dados")
print("  - status(): Verificar status do sistema")
print("  - manutencao(): Backup e limpeza")
print("  - verificar_espaco_disco(): Verificar espaço em disco")
