#!/bin/bash
# Script de instalação automática do CVM Downloader

echo "🏦 Instalando CVM Downloader..."

# Verificar Python
if ! command -v python3 &> /dev/null; then
    echo "❌ Python 3 não encontrado. Instale Python 3 primeiro."
    exit 1
fi

# Instalar dependências
echo "📦 Instalando dependências..."
pip3 install -r requirements.txt

# Testar instalação
echo "🧪 Testando instalação..."
python3 -c "import requests, pandas, schedule; print('✅ Dependências OK')"

# Executar demonstração
echo "🚀 Executando demonstração..."
python3 demo_cvm.py

echo "✅ Instalação concluída!"
echo ""
echo "💡 Próximos passos:"
echo "   python3 cvm_downloader.py --update-all"
echo "   python3 cvm_downloader.py --auto"
