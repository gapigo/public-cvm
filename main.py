#!/usr/bin/env python3
"""
CVM Ultra Robusto - Sistema Principal
Sistema completo para download e processamento de todas as bases CVM

Uso:
    python main.py --download    # Apenas download
    python main.py --process     # Apenas processamento
    python main.py --all         # Download + processamento
    python main.py --status      # Status atual
"""

import argparse
import sys
import logging
from pathlib import Path

# Adicionar src ao path
sys.path.append(str(Path(__file__).parent / "src"))

from core.cvm_ultra_downloader import CVMUltraDownloader
from core.cvm_data_processor import CVMDataProcessor

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('logs/cvm_ultra_robusto_main.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)

def main():
    """Função principal"""
    parser = argparse.ArgumentParser(description='CVM Ultra Robusto - Sistema Completo')
    parser.add_argument('--download', action='store_true', help='Executar apenas download')
    parser.add_argument('--process', action='store_true', help='Executar apenas processamento')
    parser.add_argument('--all', action='store_true', help='Executar download + processamento')
    parser.add_argument('--status', action='store_true', help='Mostrar status atual')
    parser.add_argument('--backup', action='store_true', help='Criar backup do banco')
    parser.add_argument('--cleanup', action='store_true', help='Limpar arquivos temporários')
    
    args = parser.parse_args()
    
    if not any([args.download, args.process, args.all, args.status, args.backup, args.cleanup]):
        parser.print_help()
        return
    
    try:
        if args.download or args.all:
            logger.info("🚀 INICIANDO DOWNLOAD COMPLETO CVM")
            downloader = CVMUltraDownloader()
            stats = downloader.download_all()
            logger.info(f"✅ Download concluído: {stats}")
            
            if args.backup:
                logger.info("💾 Criando backup...")
                downloader.backup_database()
        
        if args.process or args.all:
            logger.info("🔧 INICIANDO PROCESSAMENTO COMPLETO CVM")
            processor = CVMDataProcessor()
            stats = processor.process_all_files()
            logger.info(f"✅ Processamento concluído: {stats}")
        
        if args.status:
            logger.info("📊 STATUS ATUAL DO SISTEMA")
            
            # Status do download
            try:
                downloader = CVMUltraDownloader()
                download_status = downloader.get_status()
                print("\n📥 STATUS DO DOWNLOAD:")
                print(f"  Total de arquivos: {download_status['total_files']:,}")
                print(f"  Sucessos: {download_status['successful_files']:,}")
                print(f"  Falhas: {download_status['failed_files']:,}")
                print(f"  Taxa de sucesso: {download_status['success_rate']:.1f}%")
                print(f"  Tamanho total: {download_status['total_size_gb']:.1f} GB")
                
                print("\n📊 POR CATEGORIA:")
                for category, stats in download_status['category_stats'].items():
                    print(f"  {category}: {stats['success']}/{stats['total']} ({stats['success_rate']:.1f}%)")
                    
            except Exception as e:
                logger.error(f"❌ Erro ao obter status do download: {e}")
            
            # Status do processamento
            try:
                processor = CVMDataProcessor()
                process_status = processor.get_processing_status()
                print("\n🔧 STATUS DO PROCESSAMENTO:")
                print(f"  Total de arquivos: {process_status['total_files']:,}")
                print(f"  Sucessos: {process_status['successful_files']:,}")
                print(f"  Falhas: {process_status['failed_files']:,}")
                print(f"  Taxa de sucesso: {process_status['success_rate']:.1f}%")
                print(f"  Total de registros: {process_status['total_records']:,}")
                
                print("\n📊 POR CATEGORIA:")
                for category, stats in process_status['category_stats'].items():
                    print(f"  {category}: {stats['success']}/{stats['total']} ({stats['success_rate']:.1f}%) - {stats['total_registros']:,} registros")
                    
            except Exception as e:
                logger.error(f"❌ Erro ao obter status do processamento: {e}")
        
        if args.cleanup:
            logger.info("🧹 LIMPANDO ARQUIVOS TEMPORÁRIOS")
            try:
                downloader = CVMUltraDownloader()
                downloader.cleanup_temp_files()
                logger.info("✅ Limpeza concluída")
            except Exception as e:
                logger.error(f"❌ Erro na limpeza: {e}")
        
        logger.info("🎉 OPERAÇÃO CONCLUÍDA COM SUCESSO!")
        
    except Exception as e:
        logger.error(f"❌ ERRO CRÍTICO: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()

