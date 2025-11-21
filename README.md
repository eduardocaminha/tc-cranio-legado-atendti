# TC Crânio - Legado AtendTI

Pipeline para processar laudos de TC crânio do sistema legado (HSP e PSC) e identificar achados específicos.

## 📋 Visão Geral

Este projeto processa laudos médicos de tomografia computadorizada de crânio vindos de dois sistemas legados (HSP e PSC), buscando 29 achados clínicos específicos utilizando busca normalizada com regex.

## 🗂️ Arquitetura de Dados

### Bronze Layer
- **Tabela**: `innovation_dev.bronze.tc_cranio_legado_laudos`
- **Fonte**: União de `Legado_PSC.csv` + `Legado_HSP.csv`
- **Colunas adicionais**: 
  - `FONTE`: HSP ou PSC
  - `DT_PROCESSAMENTO`: timestamp do processamento

### Silver Layer
- **Tabela**: `innovation_dev.silver.tc_cranio_legado_achados`
- **Conteúdo**: Laudos que contêm pelo menos um dos achados buscados
- **Colunas principais**:
  - `CD_PACIENTE`
  - `DS_LAUDO_MEDICO`
  - `FONTE`
  - `QTD_ACHADOS`: quantidade de achados encontrados
  - `LISTA_ACHADOS`: lista separada por ";" dos achados encontrados
  - `DS_LAUDO_NORMALIZADO`: texto sem acentos em maiúsculas

### Output CSV
- **Arquivo**: `output_achados.csv`
- **Colunas**: `CD_PACIENTE`, `DS_LAUDO_MEDICO`

## 🔍 Achados Buscados (29 termos)

1. TUMOR DE PINEAL
2. PLAGIOCEFALIA ANTERIOR
3. HIDRANENCEFALIA
4. BRAQUICEFALIA
5. CISTO VENTRICULAR
6. TRIGONOCEFALIA
7. TUMOR EXTRA AXIAL SUPRATENTORIAL (ESFENOIDE)
8. TUMOR EXTRA AXIAL DA BASE DO CRÂNIO
9. POLIMICROGIRIA
10. TUMOR EXTRA AXIAL SUPRATENTORIAL (FOSSA MÉDIA)
11. DILATAÇÃO DO ESPAÇO PERIVASCULAR
12. LESÃO OCULAR
13. HEMATOMA SUBDURAL CRÔNICO AGUDIZADO
14. RECONSTRUÇÃO CRANIANA COM TELA DE TITÂNIO
15. TUMOR VENTRICULAR (VENTRÍCULOS LATERAIS, TERCEIRO VENTRÍCULO E QUARTO VENTRÍCULO)
16. CATETER INTRACRANIANO
17. LESÃO AXONAL DIFUSA
18. RECONSTRUÇÃO CRANIANA COM CIMENTO CIRÚRGICO
19. TUMOR DE ÓRBITA
20. LIPOMA INTRACRANIANO
21. METÁSTASES ÓSSEAS
22. TUMOR ÓSSEO
23. FRATURA EM AFUNDAMENTO DO CRÂNIO
24. TUMOR SELAR / PARASSELAR / SUPRASSELAR
25. CISTO DE PINEAL
26. MANIPULAÇÃO CIRÚRGICA ENDONASAL
27. TUMOR INTRA AXIAL INFRATENTORIAL (TRONCO)
28. TUMOR EXTRA AXIAL INFRATENTORIAL (FOSSA POSTERIOR)
29. TUMOR EXTRA AXIAL SUPRATENTORIAL (TENTÓRIO)

## 🔧 Lógica de Busca

### Normalização de Texto
- Remove acentos (ex: "CRÔNICO" → "CRONICO")
- Converte para maiúsculas
- Utiliza biblioteca `unidecode`

### Busca Multi-Palavra (Lógica E)
Para achados com múltiplas palavras, **todas devem estar presentes** no laudo.

Exemplo: "HEMATOMA SUBDURAL CRÔNICO AGUDIZADO"
- Busca: HEMATOMA **E** SUBDURAL **E** CRONICO **E** AGUDIZADO

### Tolerância a Variações
O regex adiciona sufixos opcionais para capturar variações:
- Plural: S, ES, IS
- Gênero: A, O, AS, OS

Exemplo: "TUMOR" também encontra "TUMORES"

### Stop Words
Palavras ignoradas na busca: E, DE, DO, DA, DOS, DAS, EM, NA, NO, NAS, NOS, COM, A, O, AS, OS, PARA, POR, UM, UMA, QUE, POR EXEMPLO, ENCONTRADA

## 📦 Arquivos do Projeto

```
tc-cranio-legado-atendti/
├── README.md                           # Este arquivo
├── INSTRUCOES.md                       # Guia de setup
├── requirements.txt                    # Dependências Python
├── 01_processar_tc_cranio_legado.py   # Notebook principal
├── Legado_PSC.csv                      # Dados fonte PSC (a adicionar)
├── Legado_HSP.csv                      # Dados fonte HSP (a adicionar)
└── output_achados.csv                  # CSV final exportado
```

## 🚀 Como Executar

### 1. Preparar Dados
Upload dos arquivos CSV para o Databricks Workspace:
- `/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/Legado_PSC.csv`
- `/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/Legado_HSP.csv`

💡 **Os CSVs são lidos diretamente** - não precisa conexão com o lake!

### 2. Executar Notebook
Executar todas as células do notebook `01_processar_tc_cranio_legado.py` no Databricks.

### 3. Verificar Resultados
- Tabela Bronze Delta: dados unificados
- Tabela Silver Delta: laudos com achados
- CSV: download do arquivo `output_achados.csv`

## 📊 Outputs Esperados

### Tabela Silver
- Laudos filtrados com achados
- Estatísticas por fonte (HSP/PSC)
- Contagem de achados por laudo

### CSV Final
- CD_PACIENTE
- DS_LAUDO_MEDICO
- Apenas laudos com pelo menos um achado

## 📝 Dependências

- PySpark (já incluído no Databricks)
- unidecode (instalado via `%pip install` no notebook)
- pandas (já incluído no Databricks)

### Instalação

As dependências são instaladas automaticamente no notebook através de:
```python
%pip install unidecode
%restart_python
```

Ou instale manualmente via `requirements.txt`:
```bash
pip install -r requirements.txt
```

## 💡 Observações

- **Sem conexão com lake**: os CSVs são lidos diretamente do DBFS
- **Tabelas Delta**: geradas no catálogo `innovation_dev`
- **Encoding**: UTF-8 com suporte a acentos

## 👨‍💻 Autor

Eduardo Caminha - Hapvida Innovation

