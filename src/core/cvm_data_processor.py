#!/usr/bin/env python3
"""
CVM Data Processor
Sistema que processa todos os arquivos baixados da CVM e os insere no banco SQLite

Funcionalidades:
- Extração de ZIPs com múltiplos encodings
- Processamento de CSVs com validação
- Mapeamento inteligente de colunas
- Inserção otimizada no banco
- Tratamento de erros robusto
- Logs detalhados de processamento
"""

import os
import sys
import zipfile
import io
import pandas as pd
import sqlite3
import logging
import time
import hashlib
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any, Union
import warnings
warnings.filterwarnings('ignore')

logger = logging.getLogger(__name__)

class CVMDataProcessor:
    """
    Processador de dados CVM que extrai e processa todos os arquivos baixados
    """
    
    def __init__(self, db_path: str = "cvm_completo_ultra_robusto.db"):
        self.db_path = db_path
        self.data_dir = Path("data")
        self.processed_files = set()
        self.stats = {
            'total_files': 0,
            'processed_files': 0,
            'failed_files': 0,
            'total_records': 0,
            'start_time': datetime.now()
        }
        
        # Configurar banco de dados
        self._setup_database()
        
        logger.info("🔧 CVM Data Processor inicializado")
    
    def _setup_database(self):
        """Configura banco de dados com todas as tabelas necessárias"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # 1. FUNDOS DE INVESTIMENTO (FI)
        
        # Cadastro de Fundos
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fi_cadastro (
                tp_fundo TEXT,
                cnpj_fundo TEXT PRIMARY KEY,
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
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Classes de Cotas
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fi_classes (
                tp_fundo TEXT,
                cnpj_fundo TEXT,
                cnpj_classe TEXT PRIMARY KEY,
                cd_classe TEXT,
                denom_classe TEXT,
                dt_ini_classe TEXT,
                dt_fim_classe TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Subclasses de Cotas
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fi_subclasses (
                tp_fundo TEXT,
                cnpj_fundo TEXT,
                cnpj_classe TEXT,
                cnpj_subclasse TEXT PRIMARY KEY,
                cd_subclasse TEXT,
                denom_subclasse TEXT,
                dt_ini_subclasse TEXT,
                dt_fim_subclasse TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Informes Diários
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fi_informes_diarios (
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
        
        # Carteiras Detalhadas (CDA) - Blocos
        cda_blocos = [
            ('fi_cda_bloco_1_titulos_publicos', 'Títulos Públicos SELIC'),
            ('fi_cda_bloco_2_cotas_fundos', 'Cotas de Fundos'),
            ('fi_cda_bloco_3_swap', 'SWAP'),
            ('fi_cda_bloco_4_ativos_codificados', 'Ativos Codificados'),
            ('fi_cda_bloco_5_depositos_prazo', 'Depósitos a Prazo'),
            ('fi_cda_bloco_6_titulos_agro_credito', 'Títulos Agro/Crédito'),
            ('fi_cda_bloco_7_investimento_exterior', 'Investimento Exterior'),
            ('fi_cda_bloco_8_demais_ativos', 'Demais Ativos'),
            ('fi_cda_confidencial', 'Dados Confidenciais'),
            ('fi_cda_fiim', 'Fundos de Índice'),
            ('fi_cda_pl', 'Patrimônio Líquido')
        ]
        
        for table_name, description in cda_blocos:
            cursor.execute(f'''
                CREATE TABLE IF NOT EXISTS {table_name} (
                    cnpj_fundo TEXT NOT NULL,
                    dt_comptc TEXT NOT NULL,
                    cd_ativo TEXT,
                    tp_ativo TEXT,
                    dt_vencto TEXT,
                    tp_aplicacao TEXT,
                    empresa_ligada TEXT,
                    vl_mercado REAL,
                    nome_emissor TEXT,
                    cpf_cnpj_emissor TEXT,
                    cd_pais TEXT,
                    cd_bolsa TEXT,
                    cd_negociacao TEXT,
                    ds_ativo TEXT,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            ''')
        
        # 2. FUNDOS IMOBILIÁRIOS (FII)
        
        # Cadastro FII
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fii_cadastro (
                cnpj_fundo TEXT PRIMARY KEY,
                denom_social TEXT,
                dt_reg TEXT,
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
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Informes FII
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fii_informes_diarios (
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
        
        # Carteiras FII
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fii_carteiras (
                cnpj_fundo TEXT NOT NULL,
                dt_comptc TEXT NOT NULL,
                cd_ativo TEXT,
                tp_ativo TEXT,
                vl_mercado REAL,
                nome_emissor TEXT,
                cpf_cnpj_emissor TEXT,
                dt_vencto TEXT,
                tp_aplicacao TEXT,
                empresa_ligada TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # 3. FUNDOS DE PREVIDÊNCIA (FP)
        
        # Cadastro FP
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fp_cadastro (
                cnpj_fundo TEXT PRIMARY KEY,
                denom_social TEXT,
                dt_reg TEXT,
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
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Informes FP
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS fp_informes_diarios (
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
        
        # 4. FACFIF e FACFII
        
        # Cadastro FACFIF
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS facfif_cadastro (
                cnpj_fundo TEXT PRIMARY KEY,
                denom_social TEXT,
                dt_reg TEXT,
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
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Cadastro FACFII
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS facfii_cadastro (
                cnpj_fundo TEXT PRIMARY KEY,
                denom_social TEXT,
                dt_reg TEXT,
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
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # 5. TABELAS DE CONTROLE
        
        # Controle de processamento
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS processamento_controle (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                arquivo TEXT UNIQUE NOT NULL,
                categoria TEXT NOT NULL,
                subcategoria TEXT NOT NULL,
                status TEXT DEFAULT 'pending',
                tentativas INTEGER DEFAULT 0,
                max_tentativas INTEGER DEFAULT 3,
                ultimo_processamento TIMESTAMP,
                registros_processados INTEGER DEFAULT 0,
                erro TEXT,
                checksum TEXT,
                tamanho_bytes INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Histórico de processamento
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS processamento_historico (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                arquivo TEXT NOT NULL,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                status TEXT NOT NULL,
                registros_processados INTEGER,
                tempo_processamento REAL,
                erro TEXT,
                checksum TEXT
            )
        ''')
        
        # Índices para performance
        indices = [
            "CREATE INDEX IF NOT EXISTS idx_fi_informes_data ON fi_informes_diarios(dt_comptc)",
            "CREATE INDEX IF NOT EXISTS idx_fi_informes_cnpj ON fi_informes_diarios(cnpj_fundo)",
            "CREATE INDEX IF NOT EXISTS idx_fii_informes_data ON fii_informes_diarios(dt_comptc)",
            "CREATE INDEX IF NOT EXISTS idx_fii_informes_cnpj ON fii_informes_diarios(cnpj_fundo)",
            "CREATE INDEX IF NOT EXISTS idx_fp_informes_data ON fp_informes_diarios(dt_comptc)",
            "CREATE INDEX IF NOT EXISTS idx_fp_informes_cnpj ON fp_informes_diarios(cnpj_fundo)",
            "CREATE INDEX IF NOT EXISTS idx_processamento_status ON processamento_controle(status)",
            "CREATE INDEX IF NOT EXISTS idx_processamento_categoria ON processamento_controle(categoria)"
        ]
        
        for idx in indices:
            try:
                cursor.execute(idx)
            except:
                pass  # Índice já existe
        
        conn.commit()
        conn.close()
        logger.info("✅ Banco de dados configurado com todas as tabelas")
    
    def _extract_zip_content(self, zip_content: bytes) -> Dict[str, pd.DataFrame]:
        """Extrai conteúdo de ZIP com múltiplos encodings"""
        dataframes = {}
        
        try:
            with zipfile.ZipFile(io.BytesIO(zip_content)) as zf:
                for filename in zf.namelist():
                    if filename.endswith('.csv'):
                        with zf.open(filename) as file:
                            # Tentar múltiplos encodings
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
                                    logger.info(f"📄 CSV extraído: {filename} ({len(df):,} registros)")
                                    break
                                except (UnicodeDecodeError, pd.errors.ParserError):
                                    continue
                            else:
                                logger.error(f"❌ Não foi possível ler: {filename}")
                                
        except Exception as e:
            logger.error(f"❌ Erro ao extrair ZIP: {e}")
            
        return dataframes
    
    def _identify_file_type(self, filename: str, content: bytes) -> Tuple[str, str]:
        """Identifica tipo e categoria do arquivo"""
        filename_lower = filename.lower()
        
        # Fundos de Investimento
        if 'cad_fi.csv' in filename_lower:
            return 'fundos_investimento', 'cadastro'
        elif 'registro_fundo_classe.zip' in filename_lower:
            return 'fundos_investimento', 'cadastro_rcvm175'
        elif 'inf_diario_fi_' in filename_lower:
            return 'fundos_investimento', 'informes_diarios'
        elif 'cda_fi_' in filename_lower:
            return 'fundos_investimento', 'carteiras_detalhadas'
        
        # Fundos Imobiliários
        elif 'cad_fii.csv' in filename_lower:
            return 'fundos_imobiliarios', 'cadastro'
        elif 'inf_diario_fii_' in filename_lower:
            return 'fundos_imobiliarios', 'informes'
        elif 'cda_fii_' in filename_lower:
            return 'fundos_imobiliarios', 'carteiras'
        
        # Fundos de Previdência
        elif 'cad_fp.csv' in filename_lower:
            return 'fundos_previdencia', 'cadastro'
        elif 'inf_diario_fp_' in filename_lower:
            return 'fundos_previdencia', 'informes'
        
        # FACFIF
        elif 'cad_facfif.csv' in filename_lower:
            return 'facfif', 'cadastro'
        elif 'inf_diario_facfif_' in filename_lower:
            return 'facfif', 'informes'
        
        # FACFII
        elif 'cad_facfii.csv' in filename_lower:
            return 'facfii', 'cadastro'
        elif 'inf_diario_facfii_' in filename_lower:
            return 'facfii', 'informes'
        
        else:
            return 'desconhecido', 'desconhecido'
    
    def _process_cadastro_fi(self, df: pd.DataFrame, conn: sqlite3.Connection):
        """Processa cadastro de fundos de investimento"""
        try:
            # Mapear colunas
            column_mapping = {
                'TP_FUNDO': 'tp_fundo',
                'CNPJ_FUNDO': 'cnpj_fundo',
                'DENOM_SOCIAL': 'denom_social',
                'DT_REG': 'dt_reg',
                'DT_CONST': 'dt_const',
                'CD_CVM': 'cd_cvm',
                'DT_CANCEL': 'dt_cancel',
                'SIT': 'sit',
                'DT_INI_SIT': 'dt_ini_sit',
                'DT_INI_ATIV': 'dt_ini_ativ',
                'DT_INI_EXERC': 'dt_ini_exerc',
                'DT_FIM_EXERC': 'dt_fim_exerc',
                'CLASSE': 'classe',
                'DT_INI_CLASSE': 'dt_ini_classe',
                'RENTAB_FUNDO': 'rentab_fundo',
                'CONDOM': 'condom',
                'FUNDO_COTAS': 'fundo_cotas',
                'FUNDO_EXCLUSIVO': 'fundo_exclusivo',
                'TRIB_LPRAZO': 'trib_lprazo',
                'PUBLICO_ALVO': 'publico_alvo',
                'ENTID_INVEST': 'entid_invest',
                'TAXA_PERFM': 'taxa_perfm',
                'INF_TAXA_PERFM': 'inf_taxa_perfm',
                'TAXA_ADM': 'taxa_adm',
                'INF_TAXA_ADM': 'inf_taxa_adm',
                'VL_PATRIM_LIQ': 'vl_patrim_liq',
                'DT_PATRIM_LIQ': 'dt_patrim_liq',
                'DIRETOR': 'diretor',
                'CNPJ_ADMIN': 'cnpj_admin',
                'ADMIN': 'admin',
                'PF_PJ_GESTOR': 'pf_pj_gestor',
                'CPF_CNPJ_GESTOR': 'cpf_cnpj_gestor',
                'GESTOR': 'gestor',
                'CNPJ_AUDITOR': 'cnpj_auditor',
                'AUDITOR': 'auditor',
                'CNPJ_CUSTODIANTE': 'cnpj_custodiante',
                'CUSTODIANTE': 'custodiante',
                'CNPJ_CONTROLADOR': 'cnpj_controlador',
                'CONTROLADOR': 'controlador',
                'INVEST_CEMPR_EXTER': 'invest_cempr_exter',
                'CLASSE_ANBIMA': 'classe_anbima'
            }
            
            # Renomear colunas
            df_renamed = df.rename(columns=column_mapping)
            
            # Adicionar coluna de atualização
            df_renamed['updated_at'] = datetime.now()
            
            # Inserir no banco
            df_renamed.to_sql('fi_cadastro', conn, if_exists='replace', index=False, method='multi')
            
            logger.info(f"✅ Cadastro FI processado: {len(df_renamed):,} registros")
            return len(df_renamed)
            
        except Exception as e:
            logger.error(f"❌ Erro ao processar cadastro FI: {e}")
            raise
    
    def _process_informes_diarios_fi(self, df: pd.DataFrame, conn: sqlite3.Connection):
        """Processa informes diários de fundos de investimento"""
        try:
            # Mapear colunas
            column_mapping = {
                'CNPJ_FUNDO': 'cnpj_fundo',
                'CNPJ_FUNDO_CLASSE': 'cnpj_fundo',
                'DT_COMPTC': 'dt_comptc',
                'VL_TOTAL': 'vl_total',
                'VL_PATRIM_LIQ': 'vl_patrim_liq',
                'VL_QUOTA': 'vl_quota',
                'CAPTC_DIA': 'captc_dia',
                'RESG_DIA': 'resg_dia',
                'NR_COTST': 'nr_cotst'
            }
            
            # Renomear colunas
            df_renamed = df.rename(columns=column_mapping)
            
            # Garantir que as colunas necessárias existem
            colunas_necessarias = ['cnpj_fundo', 'dt_comptc', 'vl_total', 
                                  'vl_patrim_liq', 'vl_quota', 'captc_dia', 
                                  'resg_dia', 'nr_cotst']
            
            for coluna in colunas_necessarias:
                if coluna not in df_renamed.columns:
                    df_renamed[coluna] = None
            
            # Adicionar coluna de atualização
            df_renamed['updated_at'] = datetime.now()
            
            # Selecionar apenas as colunas necessárias
            df_final = df_renamed[colunas_necessarias + ['updated_at']]
            
            # Inserir no banco com controle de duplicatas
            try:
                df_final.to_sql('fi_informes_diarios', conn, if_exists='append', index=False, method='multi')
            except Exception as e:
                if "UNIQUE constraint failed" in str(e):
                    # Inserir um por vez ignorando duplicatas
                    registros_inseridos = 0
                    for _, row in df_final.iterrows():
                        try:
                            row.to_frame().T.to_sql('fi_informes_diarios', conn, 
                                                  if_exists='append', index=False)
                            registros_inseridos += 1
                        except:
                            pass  # Ignora duplicatas
                    logger.info(f"✅ Informes FI processados: {registros_inseridos:,} registros (duplicatas ignoradas)")
                    return registros_inseridos
                else:
                    raise e
            
            logger.info(f"✅ Informes FI processados: {len(df_final):,} registros")
            return len(df_final)
            
        except Exception as e:
            logger.error(f"❌ Erro ao processar informes FI: {e}")
            raise
    
    def _process_cda_fi(self, df: pd.DataFrame, conn: sqlite3.Connection, filename: str):
        """Processa carteiras detalhadas (CDA) de fundos de investimento"""
        try:
            # Identificar bloco baseado no nome do arquivo
            filename_lower = filename.lower()
            
            if 'blc_1' in filename_lower:
                table_name = 'fi_cda_bloco_1_titulos_publicos'
            elif 'blc_2' in filename_lower:
                table_name = 'fi_cda_bloco_2_cotas_fundos'
            elif 'blc_3' in filename_lower:
                table_name = 'fi_cda_bloco_3_swap'
            elif 'blc_4' in filename_lower:
                table_name = 'fi_cda_bloco_4_ativos_codificados'
            elif 'blc_5' in filename_lower:
                table_name = 'fi_cda_bloco_5_depositos_prazo'
            elif 'blc_6' in filename_lower:
                table_name = 'fi_cda_bloco_6_titulos_agro_credito'
            elif 'blc_7' in filename_lower:
                table_name = 'fi_cda_bloco_7_investimento_exterior'
            elif 'blc_8' in filename_lower:
                table_name = 'fi_cda_bloco_8_demais_ativos'
            elif 'confid' in filename_lower:
                table_name = 'fi_cda_confidencial'
            elif 'fiim' in filename_lower:
                table_name = 'fi_cda_fiim'
            elif 'pl' in filename_lower:
                table_name = 'fi_cda_pl'
            else:
                logger.warning(f"⚠️ Tipo de CDA não identificado: {filename}")
                return 0
            
            # Mapear colunas comuns
            column_mapping = {
                'CNPJ_FUNDO': 'cnpj_fundo',
                'DT_COMPTC': 'dt_comptc',
                'VL_MERCADO': 'vl_mercado',
                'CD_ATIVO': 'cd_ativo',
                'TP_ATIVO': 'tp_ativo',
                'DT_VENCTO': 'dt_vencto',
                'TP_APLICACAO': 'tp_aplicacao',
                'EMPRESA_LIGADA': 'empresa_ligada',
                'NOME_EMISSOR': 'nome_emissor',
                'CPF_CNPJ_EMISSOR': 'cpf_cnpj_emissor',
                'CD_PAIS': 'cd_pais',
                'CD_BOLSA': 'cd_bolsa',
                'CD_NEGOCIACAO': 'cd_negociacao',
                'DS_ATIVO': 'ds_ativo'
            }
            
            # Renomear colunas
            df_renamed = df.rename(columns=column_mapping)
            
            # Adicionar coluna de atualização
            df_renamed['updated_at'] = datetime.now()
            
            # Inserir no banco
            df_renamed.to_sql(table_name, conn, if_exists='append', index=False, method='multi')
            
            logger.info(f"✅ CDA {table_name} processado: {len(df_renamed):,} registros")
            return len(df_renamed)
            
        except Exception as e:
            logger.error(f"❌ Erro ao processar CDA FI: {e}")
            raise
    
    def _process_file(self, file_path: Path) -> Dict[str, Any]:
        """Processa um arquivo individual"""
        start_time = time.time()
        
        try:
            # Ler arquivo
            with open(file_path, 'rb') as f:
                content = f.read()
            
            # Calcular checksum
            checksum = hashlib.md5(content).hexdigest()
            
            # Identificar tipo
            categoria, subcategoria = self._identify_file_type(file_path.name, content)
            
            if categoria == 'desconhecido':
                logger.warning(f"⚠️ Tipo de arquivo não identificado: {file_path.name}")
                return {
                    'success': False,
                    'error': 'Tipo de arquivo não identificado',
                    'registros': 0
                }
            
            # Conectar ao banco
            conn = sqlite3.connect(self.db_path)
            
            try:
                if file_path.suffix.lower() == '.zip':
                    # Processar ZIP
                    dataframes = self._extract_zip_content(content)
                    total_registros = 0
                    
                    for filename, df in dataframes.items():
                        if 'registro_fundo' in filename.lower():
                            if 'classe' in filename.lower():
                                # RCVM175 - múltiplas tabelas
                                # TODO: Implementar processamento RCVM175
                                logger.info(f"📋 RCVM175 detectado: {filename}")
                            else:
                                # Cadastro simples
                                registros = self._process_cadastro_fi(df, conn)
                                total_registros += registros
                        
                        elif 'inf_diario' in filename.lower():
                            registros = self._process_informes_diarios_fi(df, conn)
                            total_registros += registros
                        
                        elif 'cda' in filename.lower():
                            registros = self._process_cda_fi(df, conn, filename)
                            total_registros += registros
                    
                elif file_path.suffix.lower() == '.csv':
                    # Processar CSV direto
                    df = pd.read_csv(file_path, sep=';', encoding='utf-8', low_memory=False, dtype=str)
                    
                    if 'cad_fi' in file_path.name.lower():
                        registros = self._process_cadastro_fi(df, conn)
                        total_registros = registros
                    elif 'inf_diario' in file_path.name.lower():
                        registros = self._process_informes_diarios_fi(df, conn)
                        total_registros = registros
                    else:
                        logger.warning(f"⚠️ CSV não processado: {file_path.name}")
                        total_registros = 0
                
                else:
                    logger.warning(f"⚠️ Formato não suportado: {file_path.suffix}")
                    total_registros = 0
                
                # Atualizar controle de processamento
                cursor = conn.cursor()
                cursor.execute('''
                    INSERT OR REPLACE INTO processamento_controle 
                    (arquivo, categoria, subcategoria, status, registros_processados, 
                     checksum, tamanho_bytes, ultimo_processamento, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    file_path.name,
                    categoria,
                    subcategoria,
                    'success',
                    total_registros,
                    checksum,
                    len(content),
                    datetime.now(),
                    datetime.now()
                ))
                
                # Inserir no histórico
                cursor.execute('''
                    INSERT INTO processamento_historico 
                    (arquivo, status, registros_processados, tempo_processamento, checksum)
                    VALUES (?, ?, ?, ?, ?)
                ''', (
                    file_path.name,
                    'success',
                    total_registros,
                    time.time() - start_time,
                    checksum
                ))
                
                conn.commit()
                
                return {
                    'success': True,
                    'registros': total_registros,
                    'categoria': categoria,
                    'subcategoria': subcategoria,
                    'tempo': time.time() - start_time
                }
                
            finally:
                conn.close()
                
        except Exception as e:
            logger.error(f"❌ Erro ao processar {file_path.name}: {e}")
            
            # Registrar erro no banco
            try:
                conn = sqlite3.connect(self.db_path)
                cursor = conn.cursor()
                
                cursor.execute('''
                    INSERT OR REPLACE INTO processamento_controle 
                    (arquivo, categoria, subcategoria, status, erro, ultimo_processamento, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                ''', (
                    file_path.name,
                    'desconhecido',
                    'desconhecido',
                    'error',
                    str(e),
                    datetime.now(),
                    datetime.now()
                ))
                
                conn.commit()
                conn.close()
                
            except Exception as db_error:
                logger.error(f"❌ Erro ao registrar erro no banco: {db_error}")
            
            return {
                'success': False,
                'error': str(e),
                'registros': 0
            }
    
    def process_all_files(self) -> Dict[str, Any]:
        """Processa todos os arquivos baixados"""
        logger.info("🔧 INICIANDO PROCESSAMENTO DE TODOS OS ARQUIVOS")
        
        # Listar todos os arquivos
        all_files = []
        for category_dir in self.data_dir.iterdir():
            if category_dir.is_dir():
                for file_path in category_dir.rglob('*'):
                    if file_path.is_file() and file_path.suffix.lower() in ['.zip', '.csv']:
                        all_files.append(file_path)
        
        logger.info(f"📁 Encontrados {len(all_files)} arquivos para processar")
        
        # Processar arquivos
        for i, file_path in enumerate(all_files):
            logger.info(f"📊 Processando {i+1}/{len(all_files)}: {file_path.name}")
            
            result = self._process_file(file_path)
            
            if result['success']:
                self.stats['processed_files'] += 1
                self.stats['total_records'] += result['registros']
                logger.info(f"✅ {file_path.name}: {result['registros']:,} registros em {result['tempo']:.2f}s")
            else:
                self.stats['failed_files'] += 1
                logger.error(f"❌ {file_path.name}: {result['error']}")
            
            # Progresso
            progress = (i + 1) / len(all_files) * 100
            logger.info(f"📊 Progresso: {progress:.1f}% ({i+1}/{len(all_files)})")
        
        # Estatísticas finais
        end_time = datetime.now()
        duration = (end_time - self.stats['start_time']).total_seconds()
        
        final_stats = {
            'total_files': len(all_files),
            'processed_files': self.stats['processed_files'],
            'failed_files': self.stats['failed_files'],
            'success_rate': (self.stats['processed_files'] / max(len(all_files), 1)) * 100,
            'total_records': self.stats['total_records'],
            'duration_seconds': duration,
            'duration_hours': duration / 3600,
            'start_time': self.stats['start_time'].isoformat(),
            'end_time': end_time.isoformat()
        }
        
        logger.info("🎉 PROCESSAMENTO FINALIZADO!")
        logger.info(f"📊 Estatísticas finais: {final_stats}")
        
        return final_stats
    
    def get_processing_status(self) -> Dict[str, Any]:
        """Retorna status do processamento"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            # Estatísticas por categoria
            cursor.execute('''
                SELECT categoria, COUNT(*) as total, 
                       SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) as success,
                       SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) as error,
                       SUM(registros_processados) as total_registros
                FROM processamento_controle 
                GROUP BY categoria
            ''')
            
            category_stats = {}
            for row in cursor.fetchall():
                category_stats[row[0]] = {
                    'total': row[1],
                    'success': row[2],
                    'error': row[3],
                    'success_rate': (row[2] / max(row[1], 1)) * 100,
                    'total_registros': row[4] or 0
                }
            
            # Estatísticas gerais
            cursor.execute('SELECT COUNT(*) FROM processamento_controle')
            total_files = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(*) FROM processamento_controle WHERE status = "success"')
            successful_files = cursor.fetchone()[0]
            
            cursor.execute('SELECT COUNT(*) FROM processamento_controle WHERE status = "error"')
            failed_files = cursor.fetchone()[0]
            
            # Total de registros processados
            cursor.execute('SELECT SUM(registros_processados) FROM processamento_controle WHERE status = "success"')
            total_records = cursor.fetchone()[0] or 0
            
            status = {
                'total_files': total_files,
                'successful_files': successful_files,
                'failed_files': failed_files,
                'success_rate': (successful_files / max(total_files, 1)) * 100,
                'total_records': total_records,
                'category_stats': category_stats,
                'last_update': datetime.now().isoformat()
            }
            
            return status
            
        finally:
            conn.close()

if __name__ == "__main__":
    # Exemplo de uso
    processor = CVMDataProcessor()
    
    # Processar todos os arquivos
    stats = processor.process_all_files()
    
    # Mostrar status
    status = processor.get_processing_status()
    print(f"Status: {status}")

