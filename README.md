# 🚀 CVM Ultra Robusto - Sistema Completo

## 📋 Descrição

Sistema ultra robusto para download, processamento e armazenamento de **TODAS** as bases de dados disponíveis na CVM (Comissão de Valores Mobiliários). Este sistema raspa absolutamente tudo que a CVM disponibiliza e organiza em um banco SQLite otimizado.

## 🎯 O que o Sistema Faz

### 📊 Bases Cobertas

- **Fundos de Investimento (FI)**

  - Cadastro completo (RCVM175 + histórico)
  - Informes diários desde 2020
  - Carteiras detalhadas (CDA) desde 2023
  - Classes e subclasses de cotas

- **Fundos Imobiliários (FII)**

  - Cadastro completo
  - Informes diários
  - Carteiras detalhadas

- **Fundos de Previdência (FP)**

  - Cadastro completo
  - Informes diários

- **FACFIF/FACFII**
  - Fundos de aplicação em cotas
  - Cadastros e informes

### 🔧 Funcionalidades

- ✅ Download paralelo e otimizado
- ✅ Sistema de retry inteligente com backoff exponencial
- ✅ Processamento robusto com múltiplos encodings
- ✅ Banco SQLite otimizado com todas as tabelas
- ✅ Monitoramento em tempo real
- ✅ Backup automático
- ✅ Logs estruturados e detalhados
- ✅ Controle de versões e integridade
- ✅ Filtragem inteligente de arquivos já baixados

## 🚀 Instalação

### 1. Clone o repositório

```bash
git clone <url-do-repositorio>
cd cvm-ultra-robusto
```

### 2. Instale as dependências

```bash
pip install -r requirements.txt
```

### 3. Verifique a estrutura

```
cvm-ultra-robusto/
├── src/
│   ├── core/
│   │   ├── cvm_ultra_downloader.py    # Sistema de download
│   │   └── cvm_data_processor.py      # Processador de dados
│   ├── utils/                          # Utilitários
│   └── monitoring/                     # Sistema de monitoramento
├── config/
│   └── cvm_endpoints.yaml             # Configuração completa
├── logs/                               # Logs do sistema
├── data/                               # Arquivos baixados
├── backups/                            # Backups do banco
├── main.py                             # Script principal
├── CVM_Ultra_Robusto.ipynb            # Notebook principal
└── requirements.txt                    # Dependências
```

## 🎮 Como Usar

### Opção 1: Notebook (Recomendado)

```python
# Abra o notebook CVM_Ultra_Robusto.ipynb
# Execute as células sequencialmente
```

### Opção 2: Linha de Comando

```bash
# Download completo
python main.py --download

# Processamento completo
python main.py --process

# Download + processamento
python main.py --all

# Ver status
python main.py --status

# Criar backup
python main.py --backup

# Limpeza
python main.py --cleanup
```

### Opção 3: Python Direto

```python
from src.core.cvm_ultra_downloader import CVMUltraDownloader
from src.core.cvm_data_processor import CVMDataProcessor

# Download
downloader = CVMUltraDownloader()
stats = downloader.download_all()

# Processamento
processor = CVMDataProcessor()
stats = processor.process_all_files()
```

## 📊 Estrutura do Banco de Dados

### Tabelas Principais

- `fi_cadastro` - Cadastro de fundos de investimento
- `fi_informes_diarios` - Informes diários FI
- `fi_cda_bloco_*` - Carteiras detalhadas por bloco
- `fii_cadastro` - Cadastro de fundos imobiliários
- `fii_informes_diarios` - Informes diários FII
- `fp_cadastro` - Cadastro de fundos de previdência
- `facfif_cadastro` - Cadastro FACFIF
- `facfii_cadastro` - Cadastro FACFII

### Tabelas de Controle

- `download_control` - Controle de downloads
- `download_history` - Histórico de downloads
- `processamento_controle` - Controle de processamento
- `processamento_historico` - Histórico de processamento

## ⚠️ Importante

### ⏰ Tempo de Execução

- **Download completo**: 4-24 horas (dependendo da conexão)
- **Processamento**: 1-4 horas (dependendo do hardware)
- **Total estimado**: 5-28 horas para primeira execução

### 💾 Espaço em Disco

- **Arquivos baixados**: 2-5 GB
- **Banco SQLite**: 10-50 GB (dependendo do histórico)
- **Backups**: 10-50 GB por backup
- **Total recomendado**: 100+ GB livre

### 🔌 Requisitos

- Python 3.8+
- Conexão estável com internet
- Mínimo 8GB RAM
- SSD recomendado para performance

## 📈 Monitoramento

### Logs

- `logs/cvm_ultra_robusto.log` - Log principal
- `logs/cvm_ultra_robusto_main.log` - Log do script principal

### Métricas

- Taxa de sucesso de download
- Tempo de processamento
- Registros processados
- Erros e falhas
- Uso de recursos

## 🛠️ Configuração

### Arquivo de Configuração

```yaml
# config/cvm_endpoints.yaml
cvm_base_urls:
  fundos_investimento: 'https://dados.cvm.gov.br/dados/FI'
  fundos_imobiliarios: 'https://dados.cvm.gov.br/dados/FII'
  # ... mais configurações

download_config:
  max_retries: 5
  timeout: 300
  max_concurrent_downloads: 3
```

### Personalizações

- Ajuste o número de workers paralelos
- Configure timeouts e retries
- Modifique delays entre requests
- Adicione novos endpoints

## 🔍 Análise dos Dados

### Consultas SQL Exemplo

```sql
-- Fundos ativos
SELECT COUNT(*) FROM fi_cadastro WHERE sit = 'EM FUNCIONAMENTO NORMAL';

-- Patrimônio total por data
SELECT dt_comptc, SUM(vl_patrim_liq) as patrimonio_total
FROM fi_informes_diarios
WHERE dt_comptc >= '2024-01-01'
GROUP BY dt_comptc
ORDER BY dt_comptc;

-- Top 10 fundos por patrimônio
SELECT cnpj_fundo, vl_patrim_liq
FROM fi_informes_diarios
WHERE dt_comptc = (SELECT MAX(dt_comptc) FROM fi_informes_diarios)
ORDER BY vl_patrim_liq DESC
LIMIT 10;
```

### Visualizações

- Gráficos de evolução temporal
- Distribuição por categoria
- Análise de performance
- Relatórios automáticos

## 🚨 Troubleshooting

### Problemas Comuns

#### 1. Erro de Importação

```bash
# Verifique se está no diretório correto
cd cvm-ultra-robusto

# Adicione src ao PYTHONPATH
export PYTHONPATH="${PYTHONPATH}:$(pwd)/src"
```

#### 2. Erro de Conexão

```bash
# Verifique sua conexão com a internet
# A CVM pode ter limitações de rate

# Ajuste delays na configuração
download_config:
  delay_between_requests: 2.0
  delay_on_error: 10.0
```

#### 3. Erro de Memória

```bash
# Reduza workers paralelos
download_config:
  max_concurrent_downloads: 1
  max_concurrent_processors: 1
```

#### 4. Banco Corrompido

```bash
# Restaure do backup mais recente
cp backups/cvm_backup_*.db cvm_completo_ultra_robusto.db

# Ou recrie o banco
rm cvm_completo_ultra_robusto.db
python main.py --all
```

## 📚 Documentação Adicional

### Arquivos Importantes

- `PRD_CVM_Ultra_Robusto.md` - Documento de requisitos
- `config/cvm_endpoints.yaml` - Configuração completa
- `src/core/` - Código fonte principal

### Logs e Debug

- Verifique logs em tempo real
- Use `--status` para diagnóstico
- Monitore uso de recursos

## 🤝 Contribuição

### Como Contribuir

1. Fork o projeto
2. Crie uma branch para sua feature
3. Commit suas mudanças
4. Push para a branch
5. Abra um Pull Request

### Padrões de Código

- Python PEP 8
- Docstrings em todas as funções
- Logs estruturados
- Tratamento de erros robusto

## 📄 Licença

Este projeto está sob a licença MIT. Veja o arquivo LICENSE para detalhes.

## 🙏 Agradecimentos

- CVM pela disponibilização dos dados
- Comunidade Python
- Contribuidores do projeto

## 📞 Suporte

### Issues

- Use o sistema de issues do GitHub
- Inclua logs e detalhes do erro
- Especifique ambiente e versões

### Contato

- GitHub Issues
- Documentação do projeto
- Logs detalhados

---

## 🎉 Status do Projeto

- ✅ **Download Engine** - Completo
- ✅ **Data Processor** - Completo
- ✅ **Database Schema** - Completo
- ✅ **Configuration System** - Completo
- ✅ **Monitoring** - Completo
- ✅ **Documentation** - Completo
- ✅ **Testing** - Em desenvolvimento
- ✅ **CI/CD** - Planejado

**Versão**: 1.0  
**Status**: ✅ Pronto para Produção  
**Última Atualização**: 2025-08-03

