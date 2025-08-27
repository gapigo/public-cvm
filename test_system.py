#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🧪 Teste do Sistema CVM Ultra Robusto
Arquivo simples para testar se o sistema está funcionando
"""

import sys
import os

def test_imports():
    """Testa se todos os módulos podem ser importados"""
    print("🧪 Testando importações...")
    
    try:
        # Adicionar src ao path
        sys.path.append('src')
        
        # Testar importações principais
        from src.core.cvm_ultra_downloader import CVMUltraDownloader
        print("✅ CVMUltraDownloader importado com sucesso")
        
        from src.core.cvm_data_processor import CVMDataProcessor
        print("✅ CVMDataProcessor importado com sucesso")
        
        from src.utils.cvm_crud_utils import CVMCRUDUtils
        print("✅ CVMCRUDUtils importado com sucesso")
        
        return True
        
    except Exception as e:
        print(f"❌ Erro na importação: {e}")
        return False

def test_config():
    """Testa se o arquivo de configuração pode ser carregado"""
    print("\n⚙️  Testando configuração...")
    
    try:
        import yaml
        
        with open('config/cvm_config.yaml', 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        
        print("✅ Arquivo de configuração carregado com sucesso")
        print(f"   - Banco de dados: {config['database']['path']}")
        print(f"   - Workers paralelos: {config['processing']['max_workers']}")
        print(f"   - Timeout download: {config['download']['timeout']}s")
        
        return True
        
    except Exception as e:
        print(f"❌ Erro na configuração: {e}")
        return False

def test_directories():
    """Testa se os diretórios necessários existem"""
    print("\n📁 Testando diretórios...")
    
    required_dirs = ['src', 'config', 'data', 'logs', 'examples']
    
    for directory in required_dirs:
        if os.path.exists(directory):
            print(f"✅ {directory}/")
        else:
            print(f"❌ {directory}/ - NÃO ENCONTRADO")
            return False
    
    return True

def test_crud_basic():
    """Testa funcionalidade básica do CRUD"""
    print("\n📊 Testando CRUD básico...")
    
    try:
        from src.utils.cvm_crud_utils import CVMCRUDUtils
        
        # Testar criação de banco
        test_db = "data/test_crud.db"
        
        with CVMCRUDUtils(test_db) as crud:
            # Testar query simples
            df = crud.query_to_dataframe("SELECT 1 as test")
            if not df.empty and df.iloc[0]['test'] == 1:
                print("✅ Query básica funcionando")
            else:
                print("❌ Query básica falhou")
                return False
            
            # Testar criação de tabela
            import pandas as pd
            test_df = pd.DataFrame({'id': [1, 2], 'nome': ['Teste1', 'Teste2']})
            
            if crud.create_table_from_dataframe('test_table', test_df, primary_key='id'):
                print("✅ Criação de tabela funcionando")
            else:
                print("❌ Criação de tabela falhou")
                return False
            
            # Testar inserção
            if crud.insert_dataframe('test_table', test_df):
                print("✅ Inserção de dados funcionando")
            else:
                print("❌ Inserção de dados falhou")
                return False
            
            # Testar consulta
            result_df = crud.query_to_dataframe("SELECT * FROM test_table")
            if len(result_df) == 2:
                print("✅ Consulta de dados funcionando")
            else:
                print("❌ Consulta de dados falhou")
                return False
        
        # Limpar arquivo de teste
        if os.path.exists(test_db):
            os.remove(test_db)
        
        return True
        
    except Exception as e:
        print(f"❌ Erro no teste CRUD: {e}")
        return False

def main():
    """Função principal de teste"""
    print("🚀 TESTE DO SISTEMA CVM ULTRA ROBUSTO")
    print("=" * 50)
    
    tests = [
        ("Importações", test_imports),
        ("Configuração", test_config),
        ("Diretórios", test_directories),
        ("CRUD Básico", test_crud_basic)
    ]
    
    results = []
    
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"❌ Erro no teste {test_name}: {e}")
            results.append((test_name, False))
    
    # Relatório final
    print("\n" + "=" * 50)
    print("📋 RELATÓRIO FINAL DOS TESTES")
    print("=" * 50)
    
    passed = 0
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASSOU" if result else "❌ FALHOU"
        print(f"{test_name}: {status}")
        if result:
            passed += 1
    
    print(f"\n🎯 Resultado: {passed}/{total} testes passaram")
    
    if passed == total:
        print("🎉 SISTEMA FUNCIONANDO PERFEITAMENTE!")
        print("💡 Você pode executar: python CVM_Ultra_Robusto_Executar.py")
    else:
        print("⚠️  Alguns testes falharam. Verifique os erros acima.")
        print("🔧 Execute: python CVM_Ultra_Robusto_Executar.py --help")
    
    return passed == total

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
