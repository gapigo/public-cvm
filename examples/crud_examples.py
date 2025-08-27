#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🚀 CVM CRUD Utils - Exemplos de Uso
Exemplos práticos de como usar a biblioteca CRUD ultra robusta
"""

import sys
import os
import pandas as pd
from datetime import datetime

# Adicionar src ao path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src'))

from utils.cvm_crud_utils import CVMCRUDUtils, quick_query, quick_insert, get_table_schema

def exemplo_basico():
    """Exemplo básico de uso da biblioteca CRUD"""
    print("🚀 EXEMPLO BÁSICO - CVM CRUD Utils")
    print("=" * 50)
    
    # Caminho para o banco (criar se não existir)
    db_path = "data/cvm_exemplo.db"
    
    # Usar como context manager (recomendado)
    with CVMCRUDUtils(db_path) as crud:
        print(f"✅ Conectado ao banco: {db_path}")
        
        # Criar tabela de exemplo
        df_exemplo = pd.DataFrame({
            'id': range(1, 6),
            'nome': ['Fundo A', 'Fundo B', 'Fundo C', 'Fundo D', 'Fundo E'],
            'cnpj': ['12345678000101', '12345678000102', '12345678000103', '12345678000104', '12345678000105'],
            'valor': [1000000.50, 2500000.75, 500000.25, 1500000.00, 3000000.25],
            'data_criacao': [datetime.now()] * 5
        })
        
        # Criar tabela
        if crud.create_table_from_dataframe('fundos_exemplo', df_exemplo, primary_key='id'):
            print("✅ Tabela 'fundos_exemplo' criada com sucesso!")
        
        # Inserir dados
        if crud.insert_dataframe('fundos_exemplo', df_exemplo):
            print("✅ Dados inseridos com sucesso!")
        
        # Consultar dados
        df_resultado = crud.query_to_dataframe("SELECT * FROM fundos_exemplo WHERE valor > 1000000")
        print(f"📊 Consulta retornou {len(df_resultado)} registros:")
        print(df_resultado)
        
        # Estatísticas de performance
        stats = crud.get_performance_stats()
        print(f"\n📈 Estatísticas de Performance:")
        print(f"  Queries executadas: {stats['queries_executed']}")
        print(f"  Tempo médio: {stats['avg_execution_time']:.3f}s")
        print(f"  Cache hit rate: {stats['cache_hit_rate']:.2%}")

def exemplo_consultas_avancadas():
    """Exemplo de consultas avançadas"""
    print("\n🔍 EXEMPLO DE CONSULTAS AVANÇADAS")
    print("=" * 50)
    
    db_path = "data/cvm_exemplo.db"
    
    with CVMCRUDUtils(db_path) as crud:
        # Consulta com JOIN (se houver múltiplas tabelas)
        query_join = """
        SELECT 
            f.nome,
            f.valor,
            f.data_criacao
        FROM fundos_exemplo f
        WHERE f.valor > 1000000
        ORDER BY f.valor DESC
        """
        
        df_join = crud.query_to_dataframe(query_join)
        print(f"📊 Consulta com JOIN: {len(df_join)} registros")
        print(df_join)
        
        # Consulta com agregações
        query_agg = """
        SELECT 
            COUNT(*) as total_fundos,
            SUM(valor) as valor_total,
            AVG(valor) as valor_medio,
            MIN(valor) as valor_minimo,
            MAX(valor) as valor_maximo
        FROM fundos_exemplo
        """
        
        df_agg = crud.query_to_dataframe(query_agg)
        print(f"\n📊 Consulta com agregações:")
        print(df_agg)
        
        # Consulta com parâmetros
        valor_minimo = 1000000
        df_param = crud.query_to_dataframe(
            "SELECT * FROM fundos_exemplo WHERE valor > ? ORDER BY valor DESC",
            params=(valor_minimo,)
        )
        print(f"\n📊 Consulta com parâmetros (valor > {valor_minimo:,}):")
        print(df_param)

def exemplo_funcoes_rapidas():
    """Exemplo das funções rápidas (quick functions)"""
    print("\n⚡ EXEMPLO DAS FUNÇÕES RÁPIDAS")
    print("=" * 50)
    
    db_path = "data/cvm_exemplo.db"
    
    # Query rápida
    df_rapido = quick_query(db_path, "SELECT COUNT(*) as total FROM fundos_exemplo")
    print(f"📊 Total de fundos: {df_rapido.iloc[0]['total']}")
    
    # Obter schema da tabela
    schema = get_table_schema(db_path, "fundos_exemplo")
    print(f"\n📋 Schema da tabela 'fundos_exemplo':")
    for col in schema.get('columns', []):
        print(f"  - {col['name']}: {col['type']} {'(PK)' if col['primary_key'] else ''}")
    
    # Inserir dados rapidamente
    df_novo = pd.DataFrame({
        'id': [6, 7],
        'nome': ['Fundo F', 'Fundo G'],
        'cnpj': ['12345678000106', '12345678000107'],
        'valor': [750000.50, 1200000.75],
        'data_criacao': [datetime.now(), datetime.now()]
    })
    
    if quick_insert(db_path, 'fundos_exemplo', df_novo):
        print("✅ Novos dados inseridos com funções rápidas!")

def exemplo_manipulacao_dados():
    """Exemplo de manipulação de dados"""
    print("\n🔄 EXEMPLO DE MANIPULAÇÃO DE DADOS")
    print("=" * 50)
    
    db_path = "data/cvm_exemplo.db"
    
    with CVMCRUDUtils(db_path) as crud:
        # Atualizar dados
        update_query = "UPDATE fundos_exemplo SET valor = valor * 1.1 WHERE valor < 1000000"
        crud.execute_query(update_query, return_df=False)
        print("✅ Dados atualizados (aumento de 10% para fundos com valor < 1M)")
        
        # Verificar resultado
        df_atualizado = crud.query_to_dataframe("SELECT * FROM fundos_exemplo ORDER BY valor")
        print(f"\n📊 Dados após atualização:")
        print(df_atualizado)
        
        # Backup da tabela
        backup_path = "data/backup_fundos_exemplo.csv"
        if crud.backup_table('fundos_exemplo', backup_path):
            print(f"✅ Backup criado em: {backup_path}")
        
        # Informações da tabela
        table_info = crud.get_table_info('fundos_exemplo')
        print(f"\n📋 Informações da tabela:")
        print(f"  Registros: {table_info.get('row_count', 0):,}")
        print(f"  Tamanho: {table_info.get('table_size_bytes', 0) / 1024:.1f} KB")
        print(f"  Índices: {', '.join(table_info.get('indexes', []))}")

def exemplo_tratamento_erros():
    """Exemplo de tratamento de erros"""
    print("\n⚠️  EXEMPLO DE TRATAMENTO DE ERROS")
    print("=" * 50)
    
    db_path = "data/cvm_exemplo.db"
    
    with CVMCRUDUtils(db_path) as crud:
        # Query que pode falhar
        try:
            df_erro = crud.query_to_dataframe("SELECT * FROM tabela_inexistente")
            print("✅ Query executada com sucesso")
        except Exception as e:
            print(f"❌ Erro esperado: {e}")
        
        # Query com sintaxe inválida
        try:
            df_sintaxe = crud.query_to_dataframe("SELECT * FROM fundos_exemplo WHERE valor >")
            print("✅ Query executada com sucesso")
        except Exception as e:
            print(f"❌ Erro de sintaxe: {e}")
        
        # Query que retorna DataFrame vazio
        df_vazio = crud.query_to_dataframe("SELECT * FROM fundos_exemplo WHERE valor > 999999999")
        print(f"📊 Query retornou DataFrame vazio: {df_vazio.empty}")
        print(f"  Colunas: {list(df_vazio.columns)}")
        print(f"  Registros: {len(df_vazio)}")

def exemplo_performance():
    """Exemplo de otimizações de performance"""
    print("\n⚡ EXEMPLO DE PERFORMANCE")
    print("=" * 50)
    
    db_path = "data/cvm_exemplo.db"
    
    with CVMCRUDUtils(db_path) as crud:
        # Limpar cache
        crud.clear_cache()
        print("✅ Cache limpo")
        
        # Executar queries com cache
        start_time = pd.Timestamp.now()
        
        # Primeira execução (sem cache)
        df1 = crud.query_to_dataframe("SELECT * FROM fundos_exemplo", cache=True)
        time1 = (pd.Timestamp.now() - start_time).total_seconds()
        
        # Segunda execução (com cache)
        start_time = pd.Timestamp.now()
        df2 = crud.query_to_dataframe("SELECT * FROM fundos_exemplo", cache=True)
        time2 = (pd.Timestamp.now() - start_time).total_seconds()
        
        print(f"⏱️  Primeira execução: {time1:.3f}s")
        print(f"⏱️  Segunda execução (cache): {time2:.3f}s")
        print(f"🚀 Melhoria: {time1/time2:.1f}x mais rápido")
        
        # Estatísticas finais
        stats = crud.get_performance_stats()
        print(f"\n📈 Estatísticas finais:")
        print(f"  Total de queries: {stats['queries_executed']}")
        print(f"  Cache hits: {stats['cache_hits']}")
        print(f"  Cache misses: {stats['cache_misses']}")
        print(f"  Taxa de cache hit: {stats['cache_hit_rate']:.2%}")

def main():
    """Função principal para executar todos os exemplos"""
    print("🚀 CVM CRUD Utils - Exemplos Completos")
    print("=" * 60)
    
    try:
        # Executar todos os exemplos
        exemplo_basico()
        exemplo_consultas_avancadas()
        exemplo_funcoes_rapidas()
        exemplo_manipulacao_dados()
        exemplo_tratamento_erros()
        exemplo_performance()
        
        print("\n🎉 Todos os exemplos executados com sucesso!")
        print("💡 Agora você pode usar a biblioteca CRUD em seus projetos!")
        
    except Exception as e:
        print(f"\n❌ Erro durante execução dos exemplos: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
