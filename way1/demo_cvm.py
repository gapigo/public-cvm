#!/usr/bin/env python3
"""
DEMONSTRAÇÃO DO SISTEMA CVM DOWNLOADER
Este script mostra como usar o sistema de forma prática
"""

import os
import sys
import time
from cvm_downloader import CVMDownloader

def demo_completa():
    print("🚀 DEMONSTRAÇÃO COMPLETA DO SISTEMA CVM")
    print("="*50)

    # Criar instância
    downloader = CVMDownloader("demo_cvm.db")

    print("\n1️⃣ Status inicial do banco:")
    status = downloader.get_status()
    for key, value in status.items():
        print(f"   {key}: {value}")

    print("\n2️⃣ Testando download de cadastro...")
    try:
        downloader.update_cadastro()
        print("✅ Cadastro baixado com sucesso!")
    except Exception as e:
        print(f"❌ Erro no cadastro: {e}")

    print("\n3️⃣ Testando download de informes (últimos 2 meses)...")
    try:
        # Modificar temporariamente para baixar menos dados
        files = downloader.generate_monthly_files("DADOS/inf_diario_fi_{}.zip", 2)
        print(f"   Arquivos a baixar: {files[:2]}")  # Mostrar só 2

        # Baixar só primeiro arquivo para demo
        url = f"{downloader.base_url}/DOC/INF_DIARIO/{files[0]}"
        content = downloader.download_file(url)

        if content:
            print("✅ Teste de download de informes OK!")
        else:
            print("⚠️ Arquivo de informes não encontrado (normal para dados recentes)")

    except Exception as e:
        print(f"❌ Erro nos informes: {e}")

    print("\n4️⃣ Status final:")
    status = downloader.get_status()
    for key, value in status.items():
        print(f"   {key}: {value}")

    print("\n5️⃣ Verificando dados no SQLite:")
    import sqlite3
    conn = sqlite3.connect("demo_cvm.db")
    cursor = conn.cursor()

    # Listar tabelas
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
    tables = cursor.fetchall()
    print(f"   Tabelas criadas: {[t[0] for t in tables]}")

    # Exemplo de consulta
    try:
        cursor.execute("SELECT COUNT(*) FROM fundos_cadastro")
        count = cursor.fetchone()[0]
        print(f"   Fundos cadastrados: {count}")

        if count > 0:
            cursor.execute("SELECT cnpj_fundo, denom_social FROM fundos_cadastro LIMIT 3")
            exemplos = cursor.fetchall()
            print("   Exemplos de fundos:")
            for cnpj, nome in exemplos:
                print(f"     {cnpj}: {nome[:50]}...")

    except Exception as e:
        print(f"   Erro consulta: {e}")

    conn.close()

    print("\n6️⃣ Limpando arquivo de demonstração...")
    if os.path.exists("demo_cvm.db"):
        os.remove("demo_cvm.db")
        print("   Arquivo demo removido")

    print("\n✅ DEMONSTRAÇÃO CONCLUÍDA!")
    print("\n💡 Para usar o sistema real:")
    print("   python cvm_downloader.py --update-all")
    print("   python cvm_downloader.py --auto")

def exemplo_consultas():
    print("\n📊 EXEMPLOS DE CONSULTAS SQL")
    print("="*40)

    exemplos = '''
-- Ver todos os fundos cadastrados
SELECT cnpj_fundo, denom_social, tp_fundo, sit 
FROM fundos_cadastro 
LIMIT 10;

-- Ver informes diários recentes
SELECT cnpj_fundo, dt_comptc, vl_quota, vl_patrim_liq 
FROM informes_diarios 
ORDER BY dt_comptc DESC 
LIMIT 10;

-- Ver composição de carteira de um fundo
SELECT cnpj_fundo, bloco, cd_ativo, ds_ativo, vl_mercado 
FROM carteiras_fundos 
WHERE cnpj_fundo = '00.000.000/0001-00' 
ORDER BY vl_mercado DESC;

-- Estatísticas de downloads
SELECT endpoint, status, COUNT(*) as quantidade
FROM download_log 
GROUP BY endpoint, status;

-- Fundos com maior patrimônio líquido
SELECT i.cnpj_fundo, c.denom_social, MAX(i.vl_patrim_liq) as maior_pl
FROM informes_diarios i
JOIN fundos_cadastro c ON i.cnpj_fundo = c.cnpj_fundo
GROUP BY i.cnpj_fundo
ORDER BY maior_pl DESC
LIMIT 10;
'''

    print(exemplos)

if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--queries":
        exemplo_consultas()
    else:
        demo_completa()
