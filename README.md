# 🚀 CVM Ultra Robusto - Sistema Completo de Download e Processamento

Sistema ultra robusto para download e processamento de **TODAS** as bases da CVM (Comissão de Valores Mobiliários) com interface CLI inteligente e biblioteca CRUD completa.

## ✨ Características Principais

- **🔄 Download Automático**: Download automático de todas as bases da CVM
- **⚡ Processamento Robusto**: Processamento paralelo com validação automática
- **🗄️ SQLite Integrado**: Banco de dados SQLite com otimizações
- **📊 DataFrame Automático**: Conversão automática de SQL para DataFrames
- **🛡️ Ultra Robusto**: Sistema de retry, validação e tratamento de erros
- **📈 Monitoramento**: Estatísticas de performance e relatórios detalhados
- **🎯 CLI Inteligente**: Interface de linha de comando intuitiva
- **🧵 Processamento Paralelo**: Downloads e processamento simultâneos

## 🚀 Instalação Rápida

### 1. Clone o repositório

```bash
git clone https://github.com/seu-usuario/cvm-ultra-robusto.git
cd cvm-ultra-robusto
```

### 2. Instale as dependências

```bash
pip install -r requirements.txt
```

### 3. Execute o sistema

```bash
python CVM_Ultra_Robusto_Executar.py
```

## 📋 Pré-requisitos

- Python 3.8+
- 10GB+ de espaço em disco
- Conexão estável com internet
- Dependências listadas em `requirements.txt`

## 🎯 Uso Rápido

### Execução Automática (Recomendado para primeira vez)

```bash
python CVM_Ultra_Robusto_Executar.py --auto
```

### Apenas Download

```bash
python CVM_Ultra_Robusto_Executar.py --download-only
```

### Apenas Processamento

```bash
python CVM_Ultra_Robusto_Executar.py --process-only
```

### Query SQL Específica

```bash
python CVM_Ultra_Robusto_Executar.py --query "SELECT COUNT(*) FROM fi_cadastro"
```

## 🔧 Configuração

O sistema usa o arquivo `config/cvm_config.yaml` para configurações. Principais opções:

```yaml
# Configurações do banco de dados
database:
  path: 'data/cvm_ultra_robusto.db'
  backup_path: 'data/backups/'
  max_backup_files: 10

# Configurações de download
download:
  timeout: 300
  max_retries: 5
  parallel_downloads: 3

# Configurações de processamento
processing:
  batch_size: 10000
  max_workers: 4
```

## 📚 Biblioteca CRUD - Uso Avançado

### Uso Básico

```python
from src.utils.cvm_crud_utils import CVMCRUDUtils

# Usar como context manager (recomendado)
with CVMCRUDUtils("data/cvm_ultra_robusto.db") as crud:
    # Executar query e retornar DataFrame
    df = crud.query_to_dataframe("SELECT * FROM fi_cadastro LIMIT 10")
    print(df)
```

### Funções Rápidas

```python
from src.utils.cvm_crud_utils import quick_query, quick_insert

# Query rápida
df = quick_query("data/cvm_ultra_robusto.db", "SELECT COUNT(*) FROM fi_cadastro")

# Inserir DataFrame
success = quick_insert("data/cvm_ultra_robusto.db", "nova_tabela", df)
```

### Operações Avançadas

```python
with CVMCRUDUtils("data/cvm_ultra_robusto.db") as crud:
    # Criar tabela a partir de DataFrame
    crud.create_table_from_dataframe("nova_tabela", df, primary_key="id")

    # Backup de tabela
    crud.backup_table("fi_cadastro", "backup.csv")

    # Estatísticas de performance
    stats = crud.get_performance_stats()

    # Informações da tabela
    info = crud.get_table_info("fi_cadastro")
```

## 🗂️ Estrutura do Projeto

```
cvm-ultra-robusto/
├── CVM_Ultra_Robusto_Executar.py  # 🚀 Arquivo principal executável
├── config/
│   └── cvm_config.yaml            # ⚙️  Configurações do sistema
├── src/
│   ├── core/                      # 🔧 Módulos principais
│   │   ├── cvm_ultra_downloader.py
│   │   └── cvm_data_processor.py
│   └── utils/                     # 🛠️  Utilitários
│       └── cvm_crud_utils.py      # 📊 Biblioteca CRUD
├── data/                          # 💾 Banco de dados e arquivos
├── logs/                          # 📝 Logs do sistema
├── examples/                      # 📚 Exemplos de uso
│   └── crud_examples.py
└── requirements.txt               # 📦 Dependências
```

## 📊 Bases Disponíveis

O sistema baixa e processa automaticamente:

- **Fundos de Investimento (FI)**

  - Cadastro
  - Informes Diários
  - Demonstrações Anuais
  - Perfil Mensal

- **Fundos Imobiliários (FII)**

  - Cadastro
  - Informes Diários
  - Demonstrações Anuais

- **Fundos de Previdência (FP)**

  - Cadastro
  - Informes Diários

- **Administradores**
  - Cadastro
  - Informes Diários

## 🎮 Interface CLI

### Menu Principal

```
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
```

### Consultas SQL Personalizadas

O sistema inclui interface interativa para executar queries SQL:

```sql
-- Exemplos de consultas úteis
SELECT COUNT(*) FROM fi_cadastro;
SELECT * FROM fii_informes_diarios LIMIT 10;
SELECT cnpj_fundo, nome_fundo FROM fi_cadastro WHERE valor_patrimonio > 1000000;
```

## 📈 Monitoramento e Relatórios

### Estatísticas de Performance

- Queries executadas
- Tempo médio de execução
- Taxa de cache hit
- Conexões ativas

### Relatórios Automáticos

- Relatório de download
- Relatório de processamento
- Relatório do sistema
- Estatísticas de performance

## 🛡️ Recursos de Robustez

- **🔄 Retry Automático**: Tentativas automáticas em caso de falha
- **✅ Validação**: Verificação de integridade dos arquivos
- **📊 Cache Inteligente**: Cache de queries frequentes
- **🧵 Pool de Conexões**: Gerenciamento eficiente de conexões
- **💾 Backup Automático**: Backups automáticos do banco
- **🧹 Limpeza**: Limpeza automática de arquivos temporários
- **📝 Logging**: Sistema de logging completo e configurável

## 🚨 Tratamento de Erros

O sistema trata automaticamente:

- Falhas de conexão
- Arquivos corrompidos
- Timeouts de rede
- Erros de processamento
- Falhas de banco de dados

## 📊 Exemplos de Uso

### Análise de Fundos

```python
# Consultar fundos com maior patrimônio
df = crud.query_to_dataframe("""
    SELECT
        cnpj_fundo,
        nome_fundo,
        valor_patrimonio,
        data_atualizacao
    FROM fi_cadastro
    WHERE valor_patrimonio > 1000000
    ORDER BY valor_patrimonio DESC
    LIMIT 20
""")
```

### Análise Temporal

```python
# Evolução do patrimônio de um fundo
df = crud.query_to_dataframe("""
    SELECT
        data_informe,
        valor_patrimonio,
        numero_cotistas
    FROM fi_informes_diarios
    WHERE cnpj_fundo = '12345678000101'
    ORDER BY data_informe
""")
```

## 🔍 Troubleshooting

### Problema: "Módulo não encontrado"

```bash
# Verifique se está no diretório correto
cd cvm-ultra-robusto

# Instale as dependências
pip install -r requirements.txt
```

### Problema: "Erro de permissão"

```bash
# No Windows, execute como administrador
# No Linux/Mac, use sudo se necessário
sudo python CVM_Ultra_Robusto_Executar.py
```

### Problema: "Espaço insuficiente"

```bash
# Verifique espaço em disco
python CVM_Ultra_Robusto_Executar.py
# Opção 6: Verificar Espaço em Disco
```

## 📚 Documentação Adicional

- **Exemplos Completos**: `examples/crud_examples.py`
- **Configuração**: `config/cvm_config.yaml`
- **Logs**: `logs/cvm_ultra_robusto.log`

## 🤝 Contribuição

1. Fork o projeto
2. Crie uma branch para sua feature (`git checkout -b feature/AmazingFeature`)
3. Commit suas mudanças (`git commit -m 'Add some AmazingFeature'`)
4. Push para a branch (`git push origin feature/AmazingFeature`)
5. Abra um Pull Request

## 📄 Licença

Este projeto está sob a licença MIT. Veja o arquivo `LICENSE` para mais detalhes.

## 🆘 Suporte

- **Issues**: [GitHub Issues](https://github.com/seu-usuario/cvm-ultra-robusto/issues)
- **Documentação**: [Wiki do Projeto](https://github.com/seu-usuario/cvm-ultra-robusto/wiki)
- **Email**: seu-email@exemplo.com

## 🎉 Agradecimentos

- CVM pela disponibilização dos dados
- Comunidade Python
- Contribuidores do projeto

---

**🚀 CVM Ultra Robusto - Transformando dados da CVM em insights valiosos!**
