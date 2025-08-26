#!/usr/bin/env python3
"""
Sistema CVM Download Histórico - Engine Principal
Versão 2.1 - CORRIGIDO E COMPLETO

Funcionalidades:
- Download histórico desde 2020 (informes) e 2023 (CDAs)
- Estrutura correta baseada nos metadados CVM
- CDAs separados por bloco
- Cadastro completo RCVM175 + não adaptados
- Controle inteligente de downloads
- Recuperação automática de erros
"""

import requests
import sqlite3
import zipfile
import io
import pandas as pd
import os
import logging
from datetime import datetime, timedelta
import time
from pathlib import Path
import json
from typing import Dict, List, Optional, Tuple

import sys
import locale

# força UTF-8 no console - se não funcionar, cai para CP1252 sem emojis
_console_encoding = 'utf-8' if 'utf' in locale.getpreferredencoding().lower() else 'cp1252'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('cvm_downloader.log', encoding='utf-8'),
        logging.StreamHandler(stream=sys.stdout)
    ]
)

# garante que o StreamHandler use o encoding escolhido
for h in logging.getLogger().handlers:
    if isinstance(h, logging.StreamHandler):
        h.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
        try:
            h.stream.reconfigure(encoding=_console_encoding)  # Py ≥3.7
        except Exception:
            pass

logger = logging.getLogger(__name__)

class CVMHistoricalDownloader:
    """
    Sistema completo para download histórico de dados CVM
    Baseado na análise real dos metadados e estruturas
    """
    
    def __init__(self, db_path="cvm_historico.db"):
        self.db_path = db_path
        self.base_url = "https://dados.cvm.gov.br/dados/FI"
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'CVM-Historical-Downloader/2.1'
        })
        
        # Mapear estruturas baseadas nos metadados reais da CVM
        self.setup_database()
        logger.info(f"Sistema inicializado - BD: {self.db_path}")
        
    def setup_database(self):
        """Cria estrutura completa baseada nos metadados oficiais da CVM"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # 1. CADASTRO DE FUNDOS RCVM175 - Estrutura completa
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fundos_cadastro (
                tp_fundo TEXT,
                cnpj_fundo TEXT,
                denom_social TEXT,
                dt_reg TEXT,
                dt_const TEXT,
                cd_cvm TEXT,
                dt_cancel TEXT,
                sit TEXT,
                dt_ini_sit TEXT,
                dt_ini_ativ TEXT,
                dt_ini_exerc TEXT,
                dt_fim_exerc TEXT,
                classe TEXT,
                dt_ini_classe TEXT,
                rentab_fundo TEXT,
                condom TEXT,
                fundo_cotas TEXT,
                fundo_exclusivo TEXT,
                trib_lprazo TEXT,
                publico_alvo TEXT,
                entid_invest TEXT,
                taxa_perfm TEXT,
                inf_taxa_perfm TEXT,
                taxa_adm TEXT,
                inf_taxa_adm TEXT,
                vl_patrim_liq TEXT,
                dt_patrim_liq TEXT,
                diretor TEXT,
                cnpj_admin TEXT,
                admin TEXT,
                pf_pj_gestor TEXT,
                cpf_cnpj_gestor TEXT,
                gestor TEXT,
                cnpj_auditor TEXT,
                auditor TEXT,
                cnpj_custodiante TEXT,
                custodiante TEXT,
                cnpj_controlador TEXT,
                controlador TEXT,
                invest_cempr_exter TEXT,
                classe_anbima TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (cnpj_fundo)
            )
        ''')
        
        # 2. CLASSES DE COTAS RCVM175
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fundos_classes (
                tp_fundo TEXT,
                cnpj_fundo TEXT,
                cnpj_classe TEXT,
                cd_classe TEXT,
                denom_classe TEXT,
                dt_ini_classe TEXT,
                dt_fim_classe TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (cnpj_classe)
            )
        ''')
        
        # 3. SUBCLASSES DE COTAS RCVM175
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fundos_subclasses (
                tp_fundo TEXT,
                cnpj_fundo TEXT,
                cnpj_classe TEXT,
                cnpj_subclasse TEXT,
                cd_subclasse TEXT,
                denom_subclasse TEXT,
                dt_ini_subclasse TEXT,
                dt_fim_subclasse TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (cnpj_subclasse)
            )
        ''')
        
        # 4. INFORMES DIÁRIOS - Estrutura CORRETA baseada nos dados reais
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS informes_diarios (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                vl_total REAL,
                vl_quota REAL,
                vl_patrim_liq REAL,
                captc_dia REAL,
                resg_dia REAL,
                nr_cotst INTEGER,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (cnpj_fundo, dt_comptc)
            )
        ''')
        
        # 5. CDAs SEPARADOS POR BLOCO (estrutura correta)
        
        # Bloco 1: Títulos Públicos SELIC
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_1_titulos_publicos (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                cd_selic TEXT,
                dt_vencto TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 2: Cotas de Fundos
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_2_cotas_fundos (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                cnpj_fundo_cota TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 3: SWAP
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_3_swap (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                cd_swap TEXT,
                tp_aplicacao TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 4: Demais Ativos Codificados
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_4_ativos_codificados (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                cd_ativo TEXT,
                tp_ativo TEXT,
                dt_vencto TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 5: Depósitos a Prazo
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_5_depositos_prazo (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                tp_ativo TEXT,
                cnpj_emissor TEXT,
                nome_emissor TEXT,
                dt_vencto TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 6: Títulos Agronegócio e Crédito Privado
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_6_titulos_agro_credito (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                tp_ativo TEXT,
                cpf_cnpj_emissor TEXT,
                nome_emissor TEXT,
                dt_vencto TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 7: Investimento no Exterior
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_7_investimento_exterior (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                tp_ativo TEXT,
                nome_emissor TEXT,
                cd_pais TEXT,
                cd_bolsa TEXT,
                cd_negociacao TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Bloco 8: Demais Ativos Não Codificados
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_bloco_8_demais_ativos (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                tp_ativo TEXT,
                ds_ativo TEXT,
                cpf_cnpj_emissor TEXT,
                nome_emissor TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # CDAs Confidenciais e Fundos de Índice
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_confidencial (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                tp_aplicacao TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_fiim (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                cd_ativo TEXT,
                tp_ativo TEXT,
                vl_mercado REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS cda_pl (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                vl_patrim_liq REAL,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Tabela de controle de downloads históricos
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS download_historico (
                endpoint TEXT NOT NULL,
                arquivo TEXT NOT NULL,
                ano INTEGER,
                mes INTEGER,
                data_download TIMESTAMP,
                tamanho_bytes INTEGER,
                registros_processados INTEGER,
                status TEXT,
                hash_arquivo TEXT,
                PRIMARY KEY (endpoint, arquivo)
            )
        ''')
        
        # Tabela de log detalhado
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS log_operacoes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                operacao TEXT,
                endpoint TEXT,
                arquivo TEXT,
                status TEXT,
                tempo_execucao REAL,
                registros INTEGER,
                erro TEXT,
                detalhes TEXT
            )
        ''')
        
        # Índices para performance
        indices = [
            "CREATE INDEX IF NOT EXISTS idx_informes_data ON informes_diarios(dt_comptc)",
            "CREATE INDEX IF NOT EXISTS idx_informes_cnpj ON informes_diarios(cnpj_fundo)",
            "CREATE INDEX IF NOT EXISTS idx_cadastro_sit ON fundos_cadastro(sit)",
            "CREATE INDEX IF NOT EXISTS idx_download_status ON download_historico(status)",
        ]
        
        for idx in indices:
            cursor.execute(idx)
        
        conn.commit()
        conn.close()
        logger.info("[OK] Estrutura de banco criada com sucesso")
        
    def download_with_retry(self, url: str, max_retries: int = 3) -> Optional[bytes]:
        """Download com retry e controle de erro"""
        for attempt in range(max_retries):
            try:
                response = self.session.get(url, timeout=60, stream=True)
                response.raise_for_status()
                
                # Download em chunks
                content = b""
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        content += chunk
                
                logger.info(f"[OK] Download: {url} ({len(content):,} bytes)")
                return content
                
            except Exception as e:
                logger.warning(f"[x] Tentativa {attempt + 1}/{max_retries} falhou: {url} - {e}")
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)  # Backoff exponencial
                
        logger.error(f"[x] Download falhou definitivamente: {url}")
        return None
    
    def extract_csvs_from_zip(self, zip_content: bytes) -> Dict[str, pd.DataFrame]:
        """Extrai CSVs de ZIP com múltiplos encodings"""
        dataframes = {}
        
        try:
            with zipfile.ZipFile(io.BytesIO(zip_content)) as zf:
                for filename in zf.namelist():
                    if filename.endswith('.csv'):
                        with zf.open(filename) as file:
                            # Tenta múltiplos encodings
                            for encoding in ['utf-8', 'latin-1', 'cp1252', 'iso-8859-1']:
                                try:
                                    file.seek(0)
                                    df = pd.read_csv(
                                        file, 
                                        encoding=encoding, 
                                        sep=';', 
                                        low_memory=False,
                                        dtype=str  # Evita problemas de tipo
                                    )
                                    dataframes[filename] = df
                                    logger.info(f" CSV extraído: {filename} ({len(df):,} registros)")
                                    break
                                except (UnicodeDecodeError, pd.errors.ParserError):
                                    continue
                            else:
                                logger.error(f"[x] Não foi possível ler: {filename}")
                                
        except Exception as e:
            logger.error(f"[x] Erro ao extrair ZIP: {e}")
            
        return dataframes
    
    def log_operacao(self, operacao: str, endpoint: str, arquivo: str, 
                    status: str, tempo: float = 0, registros: int = 0, 
                    erro: str = None, detalhes: str = None):
        """Log detalhado das operações"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT INTO log_operacoes 
            (operacao, endpoint, arquivo, status, tempo_execucao, registros, erro, detalhes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ''', (operacao, endpoint, arquivo, status, tempo, registros, erro, detalhes))
        conn.commit()
        conn.close()
        
    def gerar_lista_arquivos_historicos(self, endpoint: str, ano_inicio: int = 2020) -> List[Tuple[str, int, int]]:
        """Gera lista completa de arquivos históricos desde ano_inicio"""
        arquivos = []
        ano_atual = datetime.now().year
        mes_atual = datetime.now().month
        
        if endpoint == 'inf_diario':
            # Arquivos anuais históricos (HIST/) - só 2020 existe
            for ano in range(2020, 2021):
                arquivo = f"HIST/inf_diario_fi_{ano}.zip"
                arquivos.append((arquivo, ano, 0))  # mes=0 indica arquivo anual
            
            # Arquivos mensais desde 2021
            for ano in range(2021, ano_atual + 1):
                mes_limite = 12 if ano < ano_atual else mes_atual
                for mes in range(1, mes_limite + 1):
                    arquivo = f"DADOS/inf_diario_fi_{ano}{mes:02d}.zip"
                    arquivos.append((arquivo, ano, mes))
                    
        elif endpoint == 'cda':
            # CDAs só existem mensalmente desde 2023
            for ano in range(2023, ano_atual + 1):
                mes_limite = 12 if ano < ano_atual else mes_atual
                for mes in range(1, mes_limite + 1):
                    arquivo = f"DADOS/cda_fi_{ano}{mes:02d}.zip"
                    arquivos.append((arquivo, ano, mes))
        
        return arquivos
    
    def arquivo_ja_baixado(self, endpoint: str, arquivo: str) -> bool:
        """Verifica se arquivo já foi baixado com sucesso"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('''
            SELECT status FROM download_historico 
            WHERE endpoint = ? AND arquivo = ? AND status = 'success'
        ''', (endpoint, arquivo))
        resultado = cursor.fetchone()
        conn.close()
        return resultado is not None
    
    def marcar_arquivo_baixado(self, endpoint: str, arquivo: str, ano: int, 
                              mes: int, tamanho: int, registros: int, status: str):
        """Marca arquivo como baixado"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        cursor.execute('''
            INSERT OR REPLACE INTO download_historico 
            (endpoint, arquivo, ano, mes, data_download, tamanho_bytes, 
             registros_processados, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ''', (endpoint, arquivo, ano, mes, datetime.now(), tamanho, registros, status))
        conn.commit()
        conn.close()
        
    def processar_cadastro_fundos(self):
        """Processa cadastro completo: RCVM175 + não adaptados"""
        logger.info(" Processando cadastro de fundos...")
        inicio = time.time()
        
        conn = sqlite3.connect(self.db_path)
        total_registros = 0
        
        # 1. BAIXAR E PROCESSAR ARQUIVO RCVM175 (ZIP com 3 CSVs)
        arquivo_rcvm175 = 'DADOS/registro_fundo_classe.zip'
        if not self.arquivo_ja_baixado('cadastro', arquivo_rcvm175):
            url = f"{self.base_url}/CAD/{arquivo_rcvm175}"
            content = self.download_with_retry(url)
            
            if content:
                try:
                    dataframes = self.extract_csvs_from_zip(content)
                    registros_rcvm175 = 0
                    
                    for nome_csv, df in dataframes.items():
                        if 'registro_fundo.csv' in nome_csv:
                            df.to_sql('fundos_cadastro', conn, if_exists='replace', index=False)
                            registros_rcvm175 += len(df)
                            logger.info(f"[OK] Fundos RCVM175: {len(df):,} registros")
                            
                        elif 'registro_classe.csv' in nome_csv:
                            df.to_sql('fundos_classes', conn, if_exists='replace', index=False)
                            registros_rcvm175 += len(df)
                            logger.info(f"[OK] Classes: {len(df):,} registros")
                            
                        elif 'registro_subclasse.csv' in nome_csv:
                            df.to_sql('fundos_subclasses', conn, if_exists='replace', index=False)
                            registros_rcvm175 += len(df)
                            logger.info(f"[OK] Subclasses: {len(df):,} registros")
                    
                    total_registros += registros_rcvm175
                    self.marcar_arquivo_baixado('cadastro', arquivo_rcvm175, 0, 0, 
                                              len(content), registros_rcvm175, 'success')
                    
                except Exception as e:
                    logger.error(f"[x] Erro processando {arquivo_rcvm175}: {e}")
                    self.marcar_arquivo_baixado('cadastro', arquivo_rcvm175, 0, 0, 
                                              len(content), 0, 'error')
        else:
            logger.info(f"[>>] Pulando {arquivo_rcvm175} (já baixado)")
        
        # 2. BAIXAR E PROCESSAR FUNDOS NÃO ADAPTADOS (CSV direto)
        arquivo_nao_adaptados = 'DADOS/cad_fi.csv'
        if not self.arquivo_ja_baixado('cadastro', arquivo_nao_adaptados):
            url = f"{self.base_url}/CAD/{arquivo_nao_adaptados}"
            content = self.download_with_retry(url)
            
            if content:
                try:
                    # Tentar múltiplos encodings
                    for encoding in ['utf-8', 'latin-1', 'cp1252', 'iso-8859-1']:
                        try:
                            df = pd.read_csv(io.BytesIO(content), sep=';', encoding=encoding, dtype=str)
                            # Inserir como append para não sobrescrever os RCVM175
                            df.to_sql('fundos_cadastro', conn, if_exists='append', index=False)
                            total_registros += len(df)
                            logger.info(f"[OK] Fundos não adaptados: {len(df):,} registros")
                            self.marcar_arquivo_baixado('cadastro', arquivo_nao_adaptados, 0, 0, 
                                                      len(content), len(df), 'success')
                            break
                        except Exception:
                            continue
                    else:
                        raise Exception("Nenhum encoding funcionou")
                        
                except Exception as e:
                    logger.error(f"[x] Erro processando {arquivo_nao_adaptados}: {e}")
                    self.marcar_arquivo_baixado('cadastro', arquivo_nao_adaptados, 0, 0, 
                                              len(content), 0, 'error')
        else:
            logger.info(f"[>>] Pulando {arquivo_nao_adaptados} (já baixado)")
        
        conn.close()
        tempo_total = time.time() - inicio
        logger.info(f"[OK] Cadastro processado: {total_registros:,} registros em {tempo_total:.1f}s")
        
    def processar_informes_diarios_historico(self):
        """Processa histórico completo de informes diários desde 2020"""
        logger.info(" Processando histórico de informes diários...")
        inicio = time.time()
        
        arquivos = self.gerar_lista_arquivos_historicos('inf_diario', 2020)
        conn = sqlite3.connect(self.db_path)
        total_registros = 0
        
        for arquivo, ano, mes in arquivos:
            if self.arquivo_ja_baixado('inf_diario', arquivo):
                logger.info(f"[>>] Pulando {arquivo} (já baixado)")
                continue
                
            url = f"{self.base_url}/DOC/INF_DIARIO/{arquivo}"
            content = self.download_with_retry(url)
            
            if not content:
                self.marcar_arquivo_baixado('inf_diario', arquivo, ano, mes, 0, 0, 'not_found')
                continue
                
            try:
                dataframes = self.extract_csvs_from_zip(content)
                registros_arquivo = 0
                
                for nome_csv, df in dataframes.items():
                    if 'inf_diario' in nome_csv.lower() and not df.empty:
                        # Mapear colunas baseado na estrutura real
                        df_processado = self.mapear_colunas_informes(df)
                        
                        # Inserir com controle de duplicatas usando INSERT OR IGNORE
                        try:
                            df_processado.to_sql('informes_diarios', conn, 
                                               if_exists='append', index=False, method='multi')
                            registros_arquivo += len(df_processado)
                        except Exception as e:
                            if "UNIQUE constraint failed" in str(e):
                                # Inserir um por vez ignorando duplicatas
                                for _, row in df_processado.iterrows():
                                    try:
                                        row.to_frame().T.to_sql('informes_diarios', conn, 
                                                              if_exists='append', index=False)
                                        registros_arquivo += 1
                                    except:
                                        pass  # Ignora duplicatas
                            else:
                                raise e
                
                total_registros += registros_arquivo
                self.marcar_arquivo_baixado('inf_diario', arquivo, ano, mes, 
                                          len(content), registros_arquivo, 'success')
                self.log_operacao('download', 'inf_diario', arquivo, 'success',
                                time.time() - inicio, registros_arquivo)
                
                logger.info(f"[OK] {arquivo}: {registros_arquivo:,} registros")
                
            except Exception as e:
                logger.error(f"[x] Erro processando {arquivo}: {e}")
                self.marcar_arquivo_baixado('inf_diario', arquivo, ano, mes, 
                                          len(content), 0, 'error')
                self.log_operacao('download', 'inf_diario', arquivo, 'error',
                                time.time() - inicio, 0, str(e))
        
        conn.close()
        tempo_total = time.time() - inicio  
        logger.info(f"[OK] Informes históricos: {total_registros:,} registros em {tempo_total:.1f}s")
        
    def mapear_colunas_informes(self, df: pd.DataFrame) -> pd.DataFrame:
        """Mapeia colunas baseado na estrutura real dos dados"""
        # Mapeamento baseado na estrutura real dos CSVs
        mapa_colunas = {
            'CNPJ_FUNDO': 'cnpj_fundo',
            'CNPJ_FUNDO_CLASSE': 'cnpj_fundo',  # Alguns arquivos usam este nome
            'DT_COMPTC': 'dt_comptc',
            'VL_TOTAL': 'vl_total',
            'VL_PATRIM_LIQ': 'vl_patrim_liq',
            'VL_QUOTA': 'vl_quota',
            'CAPTC_DIA': 'captc_dia',
            'RESG_DIA': 'resg_dia',
            'NR_COTST': 'nr_cotst'
        }
        
        # Renomear colunas existentes
        df_renamed = df.rename(columns=mapa_colunas)
        
        # Garantir que as colunas necessárias existem
        colunas_necessarias = ['cnpj_fundo', 'dt_comptc', 'vl_total', 
                              'vl_patrim_liq', 'vl_quota', 'captc_dia', 
                              'resg_dia', 'nr_cotst']
        
        for coluna in colunas_necessarias:
            if coluna not in df_renamed.columns:
                df_renamed[coluna] = None
                
        return df_renamed[colunas_necessarias]
    
    def processar_carteiras_historico(self):
        """Processa histórico completo de carteiras CDA desde 2023"""
        logger.info(" Processando histórico de carteiras CDA...")
        inicio = time.time()
        
        # CDAs só existem desde 2023
        arquivos = self.gerar_lista_arquivos_historicos('cda', 2023)
        conn = sqlite3.connect(self.db_path)
        total_registros = 0
        
        for arquivo, ano, mes in arquivos:
            if self.arquivo_ja_baixado('cda', arquivo):
                logger.info(f"[>>] Pulando {arquivo} (já baixado)")
                continue
                
            url = f"{self.base_url}/DOC/CDA/{arquivo}"
            content = self.download_with_retry(url)
            
            if not content:
                self.marcar_arquivo_baixado('cda', arquivo, ano, mes, 0, 0, 'not_found')
                continue
                
            try:
                dataframes = self.extract_csvs_from_zip(content)
                registros_arquivo = 0
                
                for nome_csv, df in dataframes.items():
                    if nome_csv.lower().startswith('cda_') and not df.empty:
                        registros_processados = self.processar_cda_por_bloco(df, nome_csv, conn)
                        registros_arquivo += registros_processados
                
                total_registros += registros_arquivo
                self.marcar_arquivo_baixado('cda', arquivo, ano, mes,
                                          len(content), registros_arquivo, 'success')
                self.log_operacao('download', 'cda', arquivo, 'success',
                                time.time() - inicio, registros_arquivo)
                
                logger.info(f"[OK] {arquivo}: {registros_arquivo:,} registros")
                
            except Exception as e:
                logger.error(f"[x] Erro processando {arquivo}: {e}")
                self.marcar_arquivo_baixado('cda', arquivo, ano, mes,
                                          len(content), 0, 'error')
                self.log_operacao('download', 'cda', arquivo, 'error',
                                time.time() - inicio, 0, str(e))
        
        conn.close()
        tempo_total = time.time() - inicio
        logger.info(f"[OK] CDAs históricos: {total_registros:,} registros em {tempo_total:.1f}s")
    
    def processar_cda_por_bloco(self, df: pd.DataFrame, nome_arquivo: str, conn) -> int:
        """Processa CDA separando por bloco conforme estrutura oficial"""
        
        # Identificar tabela de destino baseado no nome do arquivo
        mapa_blocos = {
            'blc_1': 'cda_bloco_1_titulos_publicos',
            'blc_2': 'cda_bloco_2_cotas_fundos', 
            'blc_3': 'cda_bloco_3_swap',
            'blc_4': 'cda_bloco_4_ativos_codificados',
            'blc_5': 'cda_bloco_5_depositos_prazo',
            'blc_6': 'cda_bloco_6_titulos_agro_credito',
            'blc_7': 'cda_bloco_7_investimento_exterior',
            'blc_8': 'cda_bloco_8_demais_ativos',
            'confid': 'cda_confidencial',
            'fiim': 'cda_fiim',
            'pl': 'cda_pl'
        }
        
        # Identificar tabela de destino
        tabela_destino = None
        nome_lower = nome_arquivo.lower()
        
        for padrao, tabela in mapa_blocos.items():
            if padrao in nome_lower:
                tabela_destino = tabela
                break
        
        if not tabela_destino:
            logger.warning(f" Tipo de CDA não identificado: {nome_arquivo}")
            return 0
        
        try:
            # Mapear colunas comuns - usar nomes exatos das colunas dos CSVs
            colunas_comuns = {
                'CNPJ_FUNDO': 'cnpj_fundo',
                'DT_COMPTC': 'dt_comptc',
                'VL_MERCADO': 'vl_mercado'
            }
            
            # Renomear apenas as colunas que existem
            for old_col, new_col in colunas_comuns.items():
                if old_col in df.columns:
                    df = df.rename(columns={old_col: new_col})
            
            # Inserir dados com controle de erro
            df.to_sql(tabela_destino, conn, if_exists='append', index=False, method='multi')
            return len(df)
            
        except Exception as e:
            logger.error(f"[x] Erro inserindo em {tabela_destino}: {e}")
            return 0
    
    def executar_download_completo(self):
        """Executa download histórico completo desde 2020"""
        logger.info(" INICIANDO DOWNLOAD HISTÓRICO COMPLETO")
        inicio_total = time.time()
        
        try:
            # 1. Cadastro de fundos (RCVM175 + não adaptados)
            self.processar_cadastro_fundos()
            
            # 2. Histórico de informes diários (desde 2020)
            self.processar_informes_diarios_historico()
            
            # 3. Histórico de carteiras CDA (desde 2023)
            self.processar_carteiras_historico()
            
            tempo_total = time.time() - inicio_total
            logger.info(f"[OK] DOWNLOAD HISTÓRICO COMPLETO EM {tempo_total:.1f}s")
            
            # Relatório final
            self.gerar_relatorio_final()
            
        except Exception as e:
            logger.error(f"[x] ERRO NO DOWNLOAD HISTÓRICO: {e}")
            self.log_operacao('download_completo', 'all', 'all', 'error',
                            time.time() - inicio_total, 0, str(e))
    
    def gerar_relatorio_final(self):
        """Gera relatório final das operações"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Contadores por tabela
        tabelas = [
            'fundos_cadastro',
            'fundos_classes', 
            'fundos_subclasses',
            'informes_diarios', 
            'cda_bloco_1_titulos_publicos',
            'cda_bloco_2_cotas_fundos',
            'cda_bloco_3_swap',
            'cda_bloco_4_ativos_codificados',
            'cda_bloco_5_depositos_prazo',
            'cda_bloco_6_titulos_agro_credito',
            'cda_bloco_7_investimento_exterior',
            'cda_bloco_8_demais_ativos',
            'cda_confidencial',
            'cda_fiim',
            'cda_pl'
        ]
        
        print("\n RELATÓRIO FINAL")
        print("=" * 60)
        
        for tabela in tabelas:
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {tabela}")
                count = cursor.fetchone()[0]
                print(f"{tabela:.<40} {count:>15,} registros")
            except:
                print(f"{tabela:.<40} {'ERRO':>15}")
        
        # Status dos downloads
        cursor.execute('''
            SELECT endpoint, status, COUNT(*) as qtd
            FROM download_historico 
            GROUP BY endpoint, status
            ORDER BY endpoint, status
        ''')
        
        print(f"\n STATUS DOS DOWNLOADS")
        print("-" * 40)
        for endpoint, status, qtd in cursor.fetchall():
            print(f"{endpoint} - {status}: {qtd} arquivos")
        
        # Tamanho do banco
        cursor.execute("SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()")
        size_bytes = cursor.fetchone()[0]
        size_mb = size_bytes / (1024 * 1024)
        print(f"\n Tamanho do banco: {size_mb:.1f} MB")
        
        conn.close()
        
    def get_status_detalhado(self) -> Dict:
        """Retorna status detalhado do sistema"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        status = {}
        
        # Contadores
        tabelas = ['fundos_cadastro', 'informes_diarios', 'fundos_classes', 'fundos_subclasses']
        for tabela in tabelas:
            try:
                cursor.execute(f"SELECT COUNT(*) FROM {tabela}")
                status[f'{tabela}_count'] = cursor.fetchone()[0]
            except:
                status[f'{tabela}_count'] = 0
        
        # Status downloads
        cursor.execute('SELECT endpoint, status, COUNT(*) FROM download_historico GROUP BY endpoint, status')
        status['downloads'] = {f"{ep}_{st}": count for ep, st, count in cursor.fetchall()}
        
        conn.close()
        return status

if __name__ == "__main__":
    downloader = CVMHistoricalDownloader()
    downloader.executar_download_completo()
