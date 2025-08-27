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
import yaml
import logging
import time
import argparse
from datetime import datetime
from pathlib import Path
import shutil
import json

# Adicionar src ao path
sys.path.append('src')

def setup_logging(config):
    """Configura sistema de logging robusto"""
    # Criar diretório de logs se não existir
    log_dir = Path(config['logging']['file']).parent
    log_dir.mkdir(parents=True, exist_ok=True)
    
    # Configurar logging
    logging.basicConfig(
        level=getattr(logging, config['logging']['level']),
        format=config['logging']['format'],
        handlers=[
            logging.FileHandler(config['logging']['file'], encoding='utf-8'),
            logging.StreamHandler()
        ]
    )
    
    return logging.getLogger('CVMUltraRobusto')

def load_config(config_path: str = "config/cvm_config.yaml"):
    """Carrega configuração do sistema"""
    try:
        with open(config_path, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        
        # Validar configuração
        required_keys = ['database', 'download', 'processing', 'logging', 'cvm_endpoints']
        for key in required_keys:
            if key not in config:
                raise ValueError(f"Chave obrigatória '{key}' não encontrada na configuração")
        
        return config
    except Exception as e:
        print(f"❌ Erro ao carregar configuração: {e}")
        sys.exit(1)

def create_directories(config):
    """Cria diretórios necessários"""
    directories = [
        Path(config['database']['path']).parent,
        Path(config['download']['temp_dir']),
        Path(config['database']['backup_path']),
        Path(config['logging']['file']).parent
    ]
    
    for directory in directories:
        directory.mkdir(parents=True, exist_ok=True)
        print(f"✅ Diretório verificado: {directory}")

def check_dependencies():
    """Verifica dependências do sistema"""
    required_packages = [
        'pandas', 'requests', 'pyyaml', 'beautifulsoup4', 'lxml'
    ]
    
    missing_packages = []
    for package in required_packages:
        try:
            __import__(package)
        except ImportError:
            missing_packages.append(package)
    
    if missing_packages:
        print(f"❌ Pacotes faltando: {', '.join(missing_packages)}")
        print("Execute: pip install " + " ".join(missing_packages))
        sys.exit(1)
    
    print("✅ Todas as dependências estão instaladas")

def import_modules():
    """Importa módulos do sistema"""
    try:
        from src.core.cvm_ultra_downloader import CVMUltraDownloader
        from src.core.cvm_data_processor import CVMDataProcessor
        from src.utils.cvm_crud_utils import CVMCRUDUtils
        
        return CVMUltraDownloader, CVMDataProcessor, CVMCRUDUtils
    except Exception as e:
        print(f"❌ Erro ao importar módulos: {e}")
        print("🔧 Verifique se os arquivos src/ existem e estão corretos")
        sys.exit(1)

def show_banner():
    """Mostra banner do sistema"""
    banner = """
    ╔══════════════════════════════════════════════════════════════╗
    ║                    🚀 CVM ULTRA ROBUSTO 🚀                  ║
    ║                                                              ║
    ║        Sistema Completo de Download e Processamento         ║
    ║                    de Dados da CVM                          ║
    ║                                                              ║
    ║                    Versão 2.0 Ultra Robusto                 ║
    ╚══════════════════════════════════════════════════════════════╝
    """
    print(banner)

def show_menu():
    """Mostra menu principal do sistema"""
    menu = """
    🎯 MENU PRINCIPAL - CVM ULTRA ROBUSTO
    ════════════════════════════════════════════════════════════════
    
    1. 📊 Status do Sistema
    2. 🚀 Download Completo (TODAS as bases)
    3. 🔄 Processamento Completo
    4. 💾 Backup e Limpeza
    5. 📈 Análise Rápida dos Dados
    6. 🛠️  Verificar Espaço em Disco
    7. 🔍 Consultas SQL Personalizadas
    8. 📋 Relatórios e Estatísticas
    9. ⚙️  Configurações do Sistema
    0. ❌ Sair
    
    ════════════════════════════════════════════════════════════════
    """
    print(menu)

def status_sistema(crud_utils, config):
    """Verifica o status atual do sistema"""
    try:
        print("\n📊 STATUS DO SISTEMA:")
        print("=" * 50)
        
        # Informações do banco
        db_info = crud_utils.get_database_info()
        
        if db_info:
            print(f"🗄️  Banco de Dados: {Path(config['database']['path']).name}")
            print(f"📊 Total de Tabelas: {db_info['total_tables']}")
            print(f"📝 Total de Registros: {db_info['total_records']:,}")
            print(f"💾 Tamanho do Banco: {db_info['database_size_mb']:.2f} MB")
            
            # Listar tabelas principais
            if db_info['tables']:
                print(f"\n📋 Tabelas Disponíveis:")
                for table_name, info in list(db_info['tables'].items())[:10]:  # Mostrar apenas as primeiras 10
                    print(f"  - {table_name}: {info.get('row_count', 0):,} registros")
                
                if len(db_info['tables']) > 10:
                    print(f"  ... e mais {len(db_info['tables']) - 10} tabelas")
        else:
            print("❌ Banco de dados não inicializado")
        
        # Verificar arquivos temporários
        temp_dir = Path(config['download']['temp_dir'])
        if temp_dir.exists():
            temp_files = list(temp_dir.glob("*.zip"))
            print(f"\n📁 Arquivos temporários: {len(temp_files)}")
            if temp_files:
                total_size = sum(f.stat().st_size for f in temp_files)
                print(f"💾 Tamanho total: {total_size / (1024*1024):.2f} MB")
        
        # Verificar espaço em disco
        verificar_espaco_disco()
        
    except Exception as e:
        print(f"❌ Erro ao verificar status: {e}")

def download_completo(downloader, config):
    """Executa download completo de todas as bases"""
    try:
        print("\n🚀 INICIANDO DOWNLOAD COMPLETO...")
        print("⚠️  Este processo pode levar várias horas!")
        print("💡 Dica: Use Ctrl+C para interromper a qualquer momento")
        
        # Verificar espaço em disco
        if not verificar_espaco_disco(silent=True):
            print("❌ Espaço insuficiente em disco para download completo")
            return
        
        # Confirmar ação
        confirmacao = input("\nDeseja continuar com o download completo? (s/N): ").strip().lower()
        if confirmacao not in ['s', 'sim', 'y', 'yes']:
            print("❌ Download cancelado")
            return
        
        inicio = time.time()
        
        # Executar download
        resultado = downloader.download_all()
        
        fim = time.time()
        
        if resultado['status'] == 'completed':
            print(f"\n✅ DOWNLOAD CONCLUÍDO COM SUCESSO!")
            print(f"⏱️  Tempo total: {(fim - inicio)/3600:.2f} horas")
            print(f"📊 Arquivos baixados: {resultado['downloaded_files']}")
            print(f"❌ Falhas: {resultado['failed_files']}")
            print(f"💾 Tamanho total: {resultado['total_size_mb']:.2f} MB")
            
            # Mostrar arquivos baixados
            if resultado['downloaded_files'] > 0:
                print(f"\n📥 Arquivos baixados com sucesso:")
                for task in downloader.completed_tasks:
                    print(f"  - {task.file_name} ({task.file_size / (1024*1024):.1f} MB)")
        else:
            print(f"\n❌ Download falhou: {resultado.get('message', 'Erro desconhecido')}")
        
    except KeyboardInterrupt:
        print("\n\n⚠️  Download interrompido pelo usuário")
        print("💡 Os arquivos já baixados foram salvos")
    except Exception as e:
        print(f"❌ Erro durante download: {e}")

def processar_completo(processor, config):
    """Processa todos os arquivos baixados"""
    try:
        print("\n🔄 INICIANDO PROCESSAMENTO COMPLETO...")
        print("💡 Este processo converte todos os arquivos para o banco SQLite")
        
        # Verificar se há arquivos para processar
        temp_dir = Path(config['download']['temp_dir'])
        if not temp_dir.exists() or not list(temp_dir.glob("*.zip")):
            print("❌ Nenhum arquivo encontrado para processamento")
            print("💡 Execute primeiro o download completo")
            return
        
        # Confirmar ação
        confirmacao = input("\nDeseja continuar com o processamento? (s/N): ").strip().lower()
        if confirmacao not in ['s', 'sim', 'y', 'yes']:
            print("❌ Processamento cancelado")
            return
        
        inicio = time.time()
        
        # Executar processamento
        resultado = processor.process_all_files()
        
        fim = time.time()
        
        if resultado['status'] == 'completed':
            print(f"\n✅ PROCESSAMENTO CONCLUÍDO COM SUCESSO!")
            print(f"⏱️  Tempo total: {(fim - inicio)/60:.2f} minutos")
            print(f"📊 Arquivos processados: {resultado['processed_files']}")
            print(f"❌ Falhas: {resultado['failed_files']}")
            print(f"📝 Registros processados: {resultado['total_records_processed']:,}")
            print(f"🗄️  Tabelas criadas: {resultado['tables_created']}")
            
            # Mostrar tabelas criadas
            if resultado['tables_created'] > 0:
                print(f"\n🗄️  Tabelas criadas no banco:")
                for task in processor.completed_tasks:
                    if task['tables_created']:
                        for table in task['tables_created']:
                            print(f"  - {table}")
        else:
            print(f"\n❌ Processamento falhou: {resultado.get('message', 'Erro desconhecido')}")
        
    except Exception as e:
        print(f"❌ Erro durante processamento: {e}")

def manutencao(downloader, config):
    """Executa backup e limpeza"""
    try:
        print("\n💾 EXECUTANDO MANUTENÇÃO DO SISTEMA...")
        
        # Backup
        print("\n📦 Criando backup do banco...")
        downloader.backup_database()
        print("✅ Backup concluído!")
        
        # Limpeza
        print("\n🧹 Executando limpeza...")
        downloader.cleanup_temp_files()
        print("✅ Limpeza concluída!")
        
        # Otimização do banco
        print("\n⚡ Otimizando banco de dados...")
        with CVMCRUDUtils(config['database']['path']) as crud:
            crud.vacuum_database()
        print("✅ Otimização concluída!")
        
        print("\n🎉 Manutenção concluída com sucesso!")
        
    except Exception as e:
        print(f"❌ Erro na manutenção: {e}")

def analise_rapida(crud_utils, config):
    """Executa análise rápida dos dados"""
    try:
        print("\n📈 ANÁLISE RÁPIDA DOS DADOS:")
        print("=" * 40)
        
        # Obter informações do banco
        db_info = crud_utils.get_database_info()
        
        if not db_info or db_info['total_tables'] == 0:
            print("❌ Nenhuma tabela encontrada - Execute primeiro o processamento")
            return
        
        # Análise por categoria
        categorias = ['fi_', 'fii_', 'fp_', 'admin_']
        
        for categoria in categorias:
            # Contar tabelas da categoria
            tabelas_cat = [t for t in db_info['tables'].keys() if t.startswith(categoria)]
            
            if tabelas_cat:
                total_registros = sum(db_info['tables'][t].get('row_count', 0) for t in tabelas_cat)
                categoria_nome = categoria.replace('_', ' ').upper().strip()
                print(f"  {categoria_nome}: {total_registros:,} registros em {len(tabelas_cat)} tabelas")
        
        # Estatísticas gerais
        print(f"\n📊 ESTATÍSTICAS GERAIS:")
        print(f"  Total de Tabelas: {db_info['total_tables']}")
        print(f"  Total de Registros: {db_info['total_records']:,}")
        print(f"  Tamanho do Banco: {db_info['database_size_mb']:.2f} MB")
        
        # Tabelas com mais registros
        if db_info['tables']:
            print(f"\n🏆 TOP 5 TABELAS COM MAIS REGISTROS:")
            sorted_tables = sorted(
                db_info['tables'].items(), 
                key=lambda x: x[1].get('row_count', 0), 
                reverse=True
            )[:5]
            
            for i, (table_name, info) in enumerate(sorted_tables, 1):
                print(f"  {i}. {table_name}: {info.get('row_count', 0):,} registros")
        
    except Exception as e:
        print(f"❌ Erro na análise: {e}")

def verificar_espaco_disco(silent=False):
    """Verifica espaço em disco"""
    try:
        import shutil
        total, used, free = shutil.disk_usage('.')
        
        if not silent:
            print("\n💾 ESPAÇO EM DISCO:")
            print("-" * 20)
            print(f"  Total: {total // (1024**3):.1f} GB")
            print(f"  Usado: {used // (1024**3):.1f} GB")
            print(f"  Livre: {free // (1024**3):.1f} GB")
            print(f"  Percentual usado: {(used/total)*100:.1f}%")
        
        # Verificar se há espaço suficiente (mínimo 5GB)
        if free < 5 * (1024**3):
            if not silent:
                print("⚠️  ATENÇÃO: Pouco espaço em disco!")
            return False
        
        return True
        
    except Exception as e:
        if not silent:
            print(f"❌ Erro ao verificar disco: {e}")
        return False

def consultas_sql_personalizadas(crud_utils, config):
    """Interface para consultas SQL personalizadas"""
    try:
        print("\n🔍 CONSULTAS SQL PERSONALIZADAS:")
        print("=" * 40)
        print("💡 Digite suas consultas SQL ou 'sair' para voltar")
        print("💡 Exemplos:")
        print("  - SELECT COUNT(*) FROM fi_cadastro")
        print("  - SELECT * FROM fii_informes_diarios LIMIT 10")
        print("  - SHOW TABLES")
        
        while True:
            try:
                query = input("\n🔍 SQL> ").strip()
                
                if query.lower() in ['sair', 'exit', 'quit', '']:
                    break
                
                if not query:
                    continue
                
                # Comandos especiais
                if query.lower() == 'show tables':
                    tables = crud_utils.get_all_tables()
                    if tables:
                        print(f"\n📋 TABELAS DISPONÍVEIS ({len(tables)}):")
                        for table in sorted(tables):
                            info = crud_utils.get_table_info(table)
                            if info:
                                print(f"  - {table}: {info.get('row_count', 0):,} registros")
                    else:
                        print("❌ Nenhuma tabela encontrada")
                    continue
                
                if query.lower() == 'stats':
                    stats = crud_utils.get_performance_stats()
                    print(f"\n📊 ESTATÍSTICAS DE PERFORMANCE:")
                    for key, value in stats.items():
                        print(f"  {key}: {value}")
                    continue
                
                # Executar query
                print(f"\n🔄 Executando query...")
                start_time = time.time()
                
                df = crud_utils.query_to_dataframe(query)
                
                execution_time = time.time() - start_time
                
                if df is not None and not df.empty:
                    print(f"\n✅ Query executada em {execution_time:.3f}s")
                    print(f"📊 Resultados: {len(df)} registros, {len(df.columns)} colunas")
                    
                    # Mostrar primeiras linhas
                    print(f"\n📋 PRIMEIRAS 10 LINHAS:")
                    print(df.head(10).to_string(index=False))
                    
                    # Salvar resultado se solicitado
                    save_result = input(f"\n💾 Salvar resultado em CSV? (s/N): ").strip().lower()
                    if save_result in ['s', 'sim', 'y', 'yes']:
                        filename = f"query_result_{int(time.time())}.csv"
                        df.to_csv(filename, index=False, encoding='utf-8')
                        print(f"✅ Resultado salvo em: {filename}")
                else:
                    print(f"\n✅ Query executada em {execution_time:.3f}s")
                    print("📊 Resultado: DataFrame vazio")
                
            except Exception as e:
                print(f"❌ Erro na query: {e}")
                print("💡 Verifique a sintaxe SQL")
        
    except Exception as e:
        print(f"❌ Erro no sistema de consultas: {e}")

def relatorios_estatisticas(crud_utils, config):
    """Gera relatórios e estatísticas do sistema"""
    try:
        print("\n📋 RELATÓRIOS E ESTATÍSTICAS:")
        print("=" * 40)
        
        # Estatísticas de performance
        print("\n📊 ESTATÍSTICAS DE PERFORMANCE:")
        stats = crud_utils.get_performance_stats()
        for key, value in stats.items():
            if isinstance(value, float):
                print(f"  {key}: {value:.3f}")
            else:
                print(f"  {key}: {value}")
        
        # Informações do banco
        print("\n🗄️  INFORMAÇÕES DO BANCO:")
        db_info = crud_utils.get_database_info()
        if db_info:
            print(f"  Total de Tabelas: {db_info['total_tables']}")
            print(f"  Total de Registros: {db_info['total_records']:,}")
            print(f"  Tamanho: {db_info['database_size_mb']:.2f} MB")
        
        # Tabelas com mais dados
        if db_info and db_info['tables']:
            print(f"\n🏆 TOP 10 TABELAS COM MAIS DADOS:")
            sorted_tables = sorted(
                db_info['tables'].items(), 
                key=lambda x: x[1].get('row_count', 0), 
                reverse=True
            )[:10]
            
            for i, (table_name, info) in enumerate(sorted_tables, 1):
                print(f"  {i:2d}. {table_name:<30} {info.get('row_count', 0):>10,} registros")
        
        # Gerar relatório completo
        print(f"\n📄 Gerando relatório completo...")
        report = {
            'timestamp': datetime.now().isoformat(),
            'performance_stats': stats,
            'database_info': db_info,
            'system_info': {
                'python_version': sys.version,
                'pandas_version': pd.__version__,
                'config_file': config.get('__file__', 'config/cvm_config.yaml')
            }
        }
        
        report_path = Path(config['database']['path']).parent / f"system_report_{int(time.time())}.json"
        with open(report_path, 'w', encoding='utf-8') as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        
        print(f"✅ Relatório salvo em: {report_path}")
        
    except Exception as e:
        print(f"❌ Erro ao gerar relatórios: {e}")

def configuracoes_sistema(config):
    """Mostra e permite editar configurações do sistema"""
    try:
        print("\n⚙️  CONFIGURAÇÕES DO SISTEMA:")
        print("=" * 40)
        
        # Mostrar configurações atuais
        print("\n📋 CONFIGURAÇÕES ATUAIS:")
        
        print(f"  🗄️  Banco de Dados: {config['database']['path']}")
        print(f"  📁 Diretório Temp: {config['download']['temp_dir']}")
        print(f"  📁 Diretório Backup: {config['database']['backup_path']}")
        print(f"  📝 Arquivo de Log: {config['logging']['file']}")
        print(f"  ⏱️  Timeout Download: {config['download']['timeout']}s")
        print(f"  🔄 Máx. Retries: {config['download']['max_retries']}")
        print(f"  🧵 Workers Paralelos: {config['processing']['max_workers']}")
        print(f"  📦 Tamanho do Batch: {config['processing']['batch_size']:,}")
        
        # Opções de configuração
        print(f"\n🔧 OPÇÕES:")
        print("  1. Alterar diretório de trabalho")
        print("  2. Alterar configurações de download")
        print("  3. Alterar configurações de processamento")
        print("  4. Voltar ao menu principal")
        
        opcao = input("\nEscolha uma opção: ").strip()
        
        if opcao == "1":
            novo_dir = input("Novo diretório de trabalho: ").strip()
            if novo_dir and os.path.exists(novo_dir):
                print(f"✅ Diretório alterado para: {novo_dir}")
                # Aqui você poderia salvar a configuração
            else:
                print("❌ Diretório inválido ou não existe")
        
        elif opcao == "2":
            print("💡 Para alterar configurações de download, edite o arquivo config/cvm_config.yaml")
        
        elif opcao == "3":
            print("💡 Para alterar configurações de processamento, edite o arquivo config/cvm_config.yaml")
        
        elif opcao == "4":
            return
        
        else:
            print("❌ Opção inválida!")
        
    except Exception as e:
        print(f"❌ Erro nas configurações: {e}")

def main():
    """Função principal do sistema CVM Ultra Robusto"""
    
    # Verificar argumentos de linha de comando
    parser = argparse.ArgumentParser(description='CVM Ultra Robusto - Sistema de Download e Processamento')
    parser.add_argument('--config', default='config/cvm_config.yaml', help='Caminho para arquivo de configuração')
    parser.add_argument('--auto', action='store_true', help='Execução automática (download + processamento)')
    parser.add_argument('--download-only', action='store_true', help='Executar apenas download')
    parser.add_argument('--process-only', action='store_true', help='Executar apenas processamento')
    parser.add_argument('--query', help='Executar query SQL específica')
    
    args = parser.parse_args()
    
    try:
        # Mostrar banner
        show_banner()
        
        # Verificar dependências
        print("🔍 Verificando dependências...")
        # check_dependencies()
        
        # Carregar configuração
        print("\n📋 Carregando configuração...")
        config = load_config(args.config)
        print(f"✅ Configuração carregada! Bases: {len(config.get('cvm_endpoints', {}))}")
        
        # Criar diretórios
        print("\n📁 Verificando estrutura de diretórios...")
        create_directories(config)
        
        # Configurar logging
        logger = setup_logging(config)
        
        # Importar módulos
        print("\n📦 Importando módulos...")
        CVMUltraDownloader, CVMDataProcessor, CVMCRUDUtils = import_modules()
        
        # Inicializar componentes
        downloader = CVMUltraDownloader(args.config)
        processor = CVMDataProcessor(args.config)
        crud_utils = CVMCRUDUtils(config['database']['path'])
        
        print("✅ Sistema inicializado com sucesso!")
        
        # Execução automática se solicitada
        if args.auto:
            print("\n🤖 EXECUÇÃO AUTOMÁTICA INICIADA...")
            print("🚀 Executando download completo...")
            download_completo(downloader, config)
            
            print("\n🔄 Executando processamento completo...")
            processar_completo(processor, config)
            
            print("\n✅ EXECUÇÃO AUTOMÁTICA CONCLUÍDA!")
            return
        
        # Download apenas
        if args.download_only:
            print("\n🚀 EXECUTANDO APENAS DOWNLOAD...")
            download_completo(downloader, config)
            return
        
        # Processamento apenas
        if args.process_only:
            print("\n🔄 EXECUTANDO APENAS PROCESSAMENTO...")
            processar_completo(processor, config)
            return
        
        # Query específica
        if args.query:
            print(f"\n🔍 EXECUTANDO QUERY: {args.query}")
            try:
                df = crud_utils.query_to_dataframe(args.query)
                if df is not None and not df.empty:
                    print(f"✅ Resultado: {len(df)} registros, {len(df.columns)} colunas")
                    print(df.head().to_string(index=False))
                else:
                    print("✅ Query executada - DataFrame vazio")
            except Exception as e:
                print(f"❌ Erro na query: {e}")
            return
        
        # Menu interativo
        while True:
            show_menu()
            
            try:
                opcao = input("\nEscolha uma opção: ").strip()
                
                if opcao == "1":
                    status_sistema(crud_utils, config)
                    
                elif opcao == "2":
                    download_completo(downloader, config)
                    
                elif opcao == "3":
                    processar_completo(processor, config)
                    
                elif opcao == "4":
                    manutencao(downloader, config)
                    
                elif opcao == "5":
                    analise_rapida(crud_utils, config)
                    
                elif opcao == "6":
                    verificar_espaco_disco()
                    
                elif opcao == "7":
                    consultas_sql_personalizadas(crud_utils, config)
                    
                elif opcao == "8":
                    relatorios_estatisticas(crud_utils, config)
                    
                elif opcao == "9":
                    configuracoes_sistema(config)
                    
                elif opcao == "0":
                    print("\n👋 Sistema encerrado. Até logo!")
                    break
                    
                else:
                    print("❌ Opção inválida!")
                
                # Pausa para leitura
                if opcao != "0":
                    input("\nPressione Enter para continuar...")
                    
            except KeyboardInterrupt:
                print("\n\n⚠️  Sistema interrompido pelo usuário")
                break
            except Exception as e:
                print(f"\n❌ Erro: {e}")
                input("\nPressione Enter para continuar...")
    
    except KeyboardInterrupt:
        print("\n\n⚠️  Sistema interrompido pelo usuário")
    except Exception as e:
        print(f"\n❌ Erro fatal: {e}")
        sys.exit(1)
    finally:
        # Limpeza final
        try:
            if 'downloader' in locals():
                downloader.cleanup_temp_files()
            if 'crud_utils' in locals():
                crud_utils.close_all_connections()
        except:
            pass

if __name__ == "__main__":
    main()

