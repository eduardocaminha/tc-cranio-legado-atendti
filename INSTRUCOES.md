# 📋 Instruções de Setup

## Arquivos Necessários

Você precisa adicionar 2 arquivos CSV à pasta do projeto:

### 1. Legado_PSC.csv
- Laudos do sistema PSC

### 2. Legado_HSP.csv  
- Laudos do sistema HSP

## ⚠️ Requisitos dos Arquivos

Ambos os arquivos devem ter **as mesmas colunas**, incluindo:
- `CD_PACIENTE`: código do paciente
- `DS_LAUDO_MEDICO`: texto do laudo médico
- Outras colunas relevantes do legado

## 📂 Onde Colocar os Arquivos

### Localmente (para versionamento)
```
tc-cranio-legado-atendti/
├── Legado_PSC.csv  ← colocar aqui
├── Legado_HSP.csv  ← colocar aqui
```

### No Databricks (para execução)
Os arquivos devem ser carregados para:
```
/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/Legado_PSC.csv
/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/Legado_HSP.csv
```

## 🚀 Próximos Passos

1. ✅ Adicionar os 2 arquivos CSV
2. ✅ Upload para o Databricks Workspace
3. ✅ Executar o notebook `01_processar_tc_cranio_legado.py`
4. ✅ Verificar os resultados nas tabelas Bronze e Silver
5. ✅ Download do CSV final `output_achados.csv`

## ❓ Dúvidas

Se os arquivos CSV tiverem colunas diferentes ou estrutura diferente, o notebook precisará ser ajustado na seção de leitura (célula 5.1).

