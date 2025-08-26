# Vamos criar o programa completo para baixar e atualizar automaticamente os dados da CVM
# O programa será modular e auto-atualizável

import requests
import sqlite3
import zipfile
import io
import pandas as pd
import os
import logging
from datetime import datetime, timedelta
import schedule
import time
from pathlib import Path
import threading

# Configuração de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class CVMDataDownloader:
    """
    Sistema automatizado para download e atualização dos dados da CVM
    - Cadastro de fundos
    - Informações diárias  
    - Carteiras de fundos
    """
    
    def __init__(self, db_path="cvm_data.db"):
        self.db_path = db_path
        self.base_url = "https://dados.cvm.gov.br/dados/FI"
        self.setup_database()
        
        # URLs dos endpoints principais
        self.endpoints = {
            'cadastro': {
                'url': f"{self.base_url}/CAD",
                'files': [
                    'DADOS/registro_fundo_classe.zip',
                    'DADOS/cad_fi.csv',
                    'DADOS/cad_fi_hist.zip'
                ]
            },
            'inf_diario': {
                'url': f"{self.base_url}/DOC/INF_DIARIO",
                'files': []  # Será preenchido dinamicamente
            },
            'carteira': {
                'url': f"{self.base_url}/DOC/CDA", 
                'files': []  # Será preenchido dinamicamente
            }
        }
        
    def setup_database(self):
        """Configura as tabelas do banco SQLite"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Tabela de cadastro de fundos
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fundos_cadastro (
                cnpj_fundo TEXT PRIMARY KEY,
                denom_social TEXT,
                dt_reg DATE,
                dt_constitucao DATE,
                tp_fundo TEXT,
                classe TEXT,
                sit TEXT,
                dt_ini_sit DATE,
                dt_fim_exerc DATE,
                classe_anbima TEXT,
                publico_alvo TEXT,
                invest_cempr_exter TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Tabela de informações diárias
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS informes_diarios (
                cnpj_fundo_classe TEXT,
                dt_comptc DATE,
                tp_fundo_classe TEXT,
                id_subclasse TEXT,
                vl_total REAL,
                vl_patrim_liq REAL,
                vl_quota REAL,
                captc_dia REAL,
                resg_dia REAL,
                nr_cotst INTEGER,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (cnpj_fundo_classe, dt_comptc)
            )
        ''')
        
        # Tabela de carteiras (composição das aplicações)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS carteiras_fundos (
                cnpj_fundo TEXT,
                dt_comptc DATE,
                tp_aplicacao TEXT,
                cd_ativo TEXT,
                ds_ativo TEXT,
                vl_mercado REAL,
                vl_patrim_liq REAL,
                perc_patrim_liq REAL,
                bloco INTEGER,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (cnpj_fundo, dt_comptc, tp_aplicacao, cd_ativo)
            )
        ''')
        
        # Tabela de controle de downloads
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS download_control (
                endpoint TEXT,
                filename TEXT,
                last_download TIMESTAMP,
                file_size INTEGER,
                status TEXT,
                PRIMARY KEY (endpoint, filename)
            )
        ''')
        
        conn.commit()
        conn.close()
        logger.info("Banco de dados configurado")
        
    def download_file(self, url, timeout=30):
        """Download de arquivo com tratamento de erros"""
        try:
            response = requests.get(url, timeout=timeout, stream=True)
            response.raise_for_status()
            return response.content
        except requests.exceptions.RequestException as e:
            logger.error(f"Erro ao baixar {url}: {e}")
            return None
            
    def extract_zip_to_dataframes(self, zip_content):
        """Extrai arquivos CSV de um ZIP e retorna como DataFrames"""
        dataframes = {}
        try:
            with zipfile.ZipFile(io.BytesIO(zip_content)) as zip_file:
                for filename in zip_file.namelist():
                    if filename.endswith('.csv'):
                        with zip_file.open(filename) as file:
                            # Tenta diferentes encodings
                            for encoding in ['utf-8', 'latin-1', 'cp1252']:
                                try:
                                    df = pd.read_csv(file, encoding=encoding, sep=';')
                                    dataframes[filename] = df
                                    logger.info(f"Arquivo {filename} extraído com encoding {encoding}")
                                    break
                                except UnicodeDecodeError:
                                    file.seek(0)  # Reset file position
                                    continue
                            else:
                                logger.error(f"Não foi possível ler {filename} com nenhum encoding")
        except Exception as e:
            logger.error(f"Erro ao extrair ZIP: {e}")
        return dataframes
        
    def update_cadastro_fundos(self):
        """Atualiza dados de cadastro dos fundos"""
        logger.info("Atualizando cadastro de fundos...")
        
        # Download dos arquivos de cadastro
        files_to_download = [
            ('registro_fundo_classe.zip', 'DADOS/registro_fundo_classe.zip'),
            ('cad_fi.csv', 'DADOS/cad_fi.csv'),
            ('cad_fi_hist.zip', 'DADOS/cad_fi_hist.zip')
        ]
        
        conn = sqlite3.connect(self.db_path)
        
        for file_key, file_path in files_to_download:
            url = f"{self.endpoints['cadastro']['url']}/{file_path}"
            content = self.download_file(url)
            
            if content:
                if file_path.endswith('.zip'):
                    dataframes = self.extract_zip_to_dataframes(content)
                    
                    for filename, df in dataframes.items():
                        if 'registro_fundo' in filename:
                            # Inserir dados na tabela de cadastro
                            df.to_sql('fundos_cadastro', conn, if_exists='replace', index=False)
                            logger.info(f"Dados de {filename} inseridos na tabela fundos_cadastro")
                            
                elif file_path.endswith('.csv'):
                    # Processar CSV diretamente
                    try:
                        df = pd.read_csv(io.BytesIO(content), sep=';', encoding='utf-8')
                        df.to_sql('fundos_cadastro', conn, if_exists='replace', index=False)
                        logger.info(f"Dados CSV inseridos na tabela fundos_cadastro")
                    except Exception as e:
                        logger.error(f"Erro ao processar CSV: {e}")
                        
                # Atualizar controle de download
                cursor = conn.cursor()
                cursor.execute('''
                    INSERT OR REPLACE INTO download_control 
                    (endpoint, filename, last_download, file_size, status)
                    VALUES (?, ?, ?, ?, ?)
                ''', ('cadastro', file_key, datetime.now(), len(content), 'success'))
                conn.commit()
                
        conn.close()
        logger.info("Cadastro de fundos atualizado")
        
    def generate_monthly_files(self, base_pattern, start_date=None, months_back=12):
        """Gera lista de arquivos mensais baseado em padrão"""
        if start_date is None:
            start_date = datetime.now()
            
        files = []
        for i in range(months_back):
            date = start_date - timedelta(days=30*i)  # Aproximação
            year_month = date.strftime("%Y%m")
            filename = base_pattern.format(year_month=year_month)
            files.append(filename)
            
        return files
        
    def update_informes_diarios(self):
        """Atualiza informes diários dos fundos"""
        logger.info("Atualizando informes diários...")
        
        # Gerar lista de arquivos mensais dos últimos 12 meses
        monthly_files = self.generate_monthly_files("DADOS/inf_diario_fi_{year_month}.zip")
        
        conn = sqlite3.connect(self.db_path)
        
        for filename in monthly_files:
            url = f"{self.endpoints['inf_diario']['url']}/{filename}"
            content = self.download_file(url)
            
            if content:
                dataframes = self.extract_zip_to_dataframes(content)
                
                for csv_filename, df in dataframes.items():
                    if 'inf_diario' in csv_filename:
                        # Padronizar nomes das colunas
                        column_mapping = {
                            'CNPJ_FUNDO': 'cnpj_fundo_classe',
                            'DT_COMPTC': 'dt_comptc', 
                            'TP_FUNDO': 'tp_fundo_classe',
                            'VL_TOTAL': 'vl_total',
                            'VL_QUOTA': 'vl_quota',
                            'VL_PATRIM_LIQ': 'vl_patrim_liq',
                            'CAPTC_DIA': 'captc_dia',
                            'RESG_DIA': 'resg_dia',
                            'NR_COTST': 'nr_cotst'
                        }
                        
                        df = df.rename(columns=column_mapping)
                        
                        # Inserir dados (append mode para dados históricos)
                        df.to_sql('informes_diarios', conn, if_exists='append', index=False)
                        logger.info(f"Dados de {csv_filename} inseridos")
                        
                # Atualizar controle
                cursor = conn.cursor()
                cursor.execute('''
                    INSERT OR REPLACE INTO download_control 
                    (endpoint, filename, last_download, file_size, status)
                    VALUES (?, ?, ?, ?, ?)
                ''', ('inf_diario', filename, datetime.now(), len(content), 'success'))
                conn.commit()
            else:
                logger.warning(f"Não foi possível baixar {filename}")
                
        conn.close()
        logger.info("Informes diários atualizados")
        
    def update_carteiras_fundos(self):
        """Atualiza dados de carteiras dos fundos"""  
        logger.info("Atualizando carteiras de fundos...")
        
        # Gerar lista de arquivos mensais
        monthly_files = self.generate_monthly_files("DADOS/cda_fi_{year_month}.zip")
        
        conn = sqlite3.connect(self.db_path)
        
        for filename in monthly_files:
            url = f"{self.endpoints['carteira']['url']}/{filename}"
            content = self.download_file(url)
            
            if content:
                dataframes = self.extract_zip_to_dataframes(content)
                
                for csv_filename, df in dataframes.items():
                    if 'cda_fi' in csv_filename and 'BLC' in csv_filename:
                        # Processar dados de carteira por bloco
                        # Padronizar colunas principais
                        basic_columns = ['CNPJ_FUNDO', 'DT_COMPTC']
                        if all(col in df.columns for col in basic_columns):
                            df = df.rename(columns={
                                'CNPJ_FUNDO': 'cnpj_fundo',
                                'DT_COMPTC': 'dt_comptc'
                            })
                            
                            # Adicionar bloco baseado no nome do arquivo
                            if 'BLC_1' in csv_filename:
                                df['bloco'] = 1
                            elif 'BLC_2' in csv_filename:  
                                df['bloco'] = 2
                            # ... outros blocos
                            
                            df.to_sql('carteiras_fundos', conn, if_exists='append', index=False)
                            logger.info(f"Dados de {csv_filename} inseridos")
                            
                # Atualizar controle
                cursor = conn.cursor()
                cursor.execute('''
                    INSERT OR REPLACE INTO download_control 
                    (endpoint, filename, last_download, file_size, status)
                    VALUES (?, ?, ?, ?, ?)
                ''', ('carteira', filename, datetime.now(), len(content), 'success'))
                conn.commit()
            else:
                logger.warning(f"Não foi possível baixar {filename}")
                
        conn.close()
        logger.info("Carteiras de fundos atualizadas")
        
    def full_update(self):
        """Executa atualização completa de todos os dados"""
        logger.info("Iniciando atualização completa dos dados CVM...")
        
        try:
            self.update_cadastro_fundos()
            self.update_informes_diarios() 
            self.update_carteiras_fundos()
            logger.info("Atualização completa finalizada com sucesso")
        except Exception as e:
            logger.error(f"Erro durante atualização completa: {e}")
            
    def get_database_status(self):
        """Retorna status do banco de dados"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        status = {}
        
        # Contar registros por tabela
        tables = ['fundos_cadastro', 'informes_diarios', 'carteiras_fundos', 'download_control']
        for table in tables:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            status[table] = count
            
        # Último download por endpoint
        cursor.execute('''
            SELECT endpoint, MAX(last_download) as last_update 
            FROM download_control 
            GROUP BY endpoint
        ''')
        
        status['last_updates'] = dict(cursor.fetchall())
        
        conn.close()
        return status
        
    def schedule_updates(self):
        """Agenda atualizações automáticas"""
        # Atualização diária às 9h (após a atualização da CVM às 8h)
        schedule.every().day.at("09:00").do(self.update_cadastro_fundos)
        schedule.every().day.at("09:30").do(self.update_informes_diarios)
        
        # Atualização semanal das carteiras (segunda-feira às 10h)
        schedule.every().monday.at("10:00").do(self.update_carteiras_fundos)
        
        # Atualização completa mensal
        schedule.every().month.do(self.full_update)
        
        logger.info("Atualizações agendadas configuradas")
        
        # Loop de execução
        while True:
            schedule.run_pending()
            time.sleep(60)  # Verifica a cada minuto

# Exemplo de uso do sistema
if __name__ == "__main__":
    print("=== SISTEMA DE DOWNLOAD DE DADOS CVM ===")
    print("Criando instância do downloader...")
    
    # Inicializar o sistema
    downloader = CVMDataDownloader("cvm_database.db")
    
    print("Sistema inicializado com sucesso!")
    print(f"Banco de dados: {downloader.db_path}")
    print("\nOpções disponíveis:")
    print("1. Atualização completa única")
    print("2. Iniciar modo automático (execução contínua)")
    print("3. Ver status do banco")
    
    # Para demonstração, vamos mostrar como usar
    print("\n--- DEMONSTRAÇÃO ---")
    print("Status atual do banco:")
    status = downloader.get_database_status()
    for key, value in status.items():
        print(f"{key}: {value}")