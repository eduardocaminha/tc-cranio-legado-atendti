# Databricks notebook source
# MAGIC %md
# MAGIC # Processamento TC Crânio - Legado AtendTI
# MAGIC 
# MAGIC Pipeline para processar laudos de TC crânio do legado (HSP e PSC).
# MAGIC 
# MAGIC **Etapas:**
# MAGIC 1. Bronze: Unificar Legado_PSC.csv e Legado_HSP.csv com coluna FONTE
# MAGIC 2. Silver: Buscar achados específicos nos laudos usando regex normalizado
# MAGIC 3. Exportar CSV final com CD_PACIENTE e DS_LAUDO_MEDICO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Instalação de Dependências

# COMMAND ----------

# MAGIC %pip install unidecode

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Imports e Configuração

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
import pandas as pd
import re
from unidecode import unidecode

print("✅ Bibliotecas importadas!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Configuração

# COMMAND ----------

# Caminho dos arquivos fonte
PATH_PSC = "/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/Legado_PSC.csv"
PATH_HSP = "/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/Legado_HSP.csv"

# Configuração das tabelas Delta
TABELA_BRONZE = "innovation_dev.bronze.tc_cranio_legado_laudos"
TABELA_SILVER = "innovation_dev.silver.tc_cranio_legado_achados"

# Caminho para exportação CSV
PATH_OUTPUT_CSV = "/Workspace/Innovation/t_eduardo.caminha/tc-cranio-legado-atendti/output_achados.csv"

print(f"📊 Tabelas Delta:")
print(f"   Bronze: {TABELA_BRONZE}")
print(f"   Silver: {TABELA_SILVER}")
print(f"   Output CSV: {PATH_OUTPUT_CSV}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Lista de Achados

# COMMAND ----------

achados = [
    "TUMOR DE PINEAL",
    "PLAGIOCEFALIA ANTERIOR",
    "HIDRANENCEFALIA",
    "BRAQUICEFALIA",
    "CISTO VENTRICULAR",
    "TRIGONOCEFALIA",
    "TUMOR EXTRA AXIAL SUPRATENTORIAL (ESFENOIDE)",
    "TUMOR EXTRA AXIAL DA BASE DO CRÂNIO",
    "POLIMICROGIRIA",
    "TUMOR EXTRA AXIAL SUPRATENTORIAL (FOSSA MÉDIA)",
    "DILATAÇÃO DO ESPAÇO PERIVASCULAR",
    "LESÃO OCULAR",
    "HEMATOMA SUBDURAL CRÔNICO AGUDIZADO",
    "RECONSTRUÇÃO CRANIANA COM TELA DE TITÂNIO",
    "TUMOR VENTRICULAR (VENTRÍCULOS LATERAIS, TERCEIRO VENTRÍCULO E QUARTO VENTRÍCULO)",
    "CATETER INTRACRANIANO",
    "LESÃO AXONAL DIFUSA",
    "RECONSTRUÇÃO CRANIANA COM CIMENTO CIRÚRGICO",
    "TUMOR DE ÓRBITA",
    "LIPOMA INTRACRANIANO",
    "METÁSTASES ÓSSEAS",
    "TUMOR ÓSSEO",
    "FRATURA EM AFUNDAMENTO DO CRÂNIO",
    "TUMOR SELAR / PARASSELAR / SUPRASSELAR",
    "CISTO DE PINEAL",
    "MANIPULAÇÃO CIRÚRGICA ENDONASAL",
    "TUMOR INTRA AXIAL INFRATENTORIAL (TRONCO)",
    "TUMOR EXTRA AXIAL INFRATENTORIAL (FOSSA POSTERIOR)",
    "TUMOR EXTRA AXIAL SUPRATENTORIAL (TENTÓRIO)"
]

print(f"📋 Total de achados a buscar: {len(achados)}")
print(f"\nExemplos:")
for i, achado in enumerate(achados[:5], 1):
    print(f"   {i}. {achado}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Funções de Normalização e Regex

# COMMAND ----------

def normalize_text(text):
    """
    Função Python para limpar o texto:
    1. Remove acentos (e.g., "CRÔNICO" -> "CRONICO")
    2. Converte para maiúsculas
    """
    if text is None:
        return None
    # unidecode remove acentos
    normalized = unidecode(text) 
    # Converte para maiúsculas
    return normalized.upper()

# Registra a função como uma UDF (User Defined Function) do Spark
normalize_udf = udf(normalize_text, StringType())

# Palavras a serem ignoradas na busca (normalizadas)
stop_words = {
    "E", "DE", "DO", "DA", "DOS", "DAS", "EM", "NA", "NO", "NAS", "NOS", 
    "COM", "A", "O", "AS", "OS", "PARA", "POR", "UM", "UMA", "QUE", "POR EXEMPLO",
    "ENCONTRADA"
}

def build_keyword_regex(keyword):
    """
    Cria um padrão Regex para uma única palavra-chave.
    Normaliza, remove stop-words e adiciona sufixos de plural/gênero.
    """
    norm_keyword = normalize_text(keyword)
    
    # Ignora stop words e palavras muito curtas
    if norm_keyword in stop_words or len(norm_keyword) <= 2: 
        return None
        
    escaped_keyword = re.escape(norm_keyword)
    
    # \b = word boundary (limite de palavra)
    # (S|IS|ES|A|O|AS|OS)? = sufixos (plural, genero)
    return r"\b" + escaped_keyword + r"(S|IS|ES|A|O|AS|OS)?\b"

print("✅ Funções de normalização registradas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. ETAPA BRONZE - Unificar Arquivos Legado

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.1. Carregar e Unificar Arquivos

# COMMAND ----------

# Carregar PSC usando file:/ para Workspace files
# Configurações baseadas na exportação: delimitador vírgula, aspas duplas, UTF-8, com cabeçalho
df_psc = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("encoding", "UTF-8") \
    .option("sep", ",") \
    .option("quote", "\"") \
    .option("escape", "\"") \
    .option("multiLine", "true") \
    .option("ignoreLeadingWhiteSpace", "true") \
    .option("ignoreTrailingWhiteSpace", "true") \
    .load(f"file:{PATH_PSC.replace('/Workspace', '/Workspace')}")
df_psc = df_psc.withColumn("FONTE", lit("PSC"))

# Carregar HSP usando file:/ para Workspace files
# Configurações baseadas na exportação: delimitador vírgula, aspas duplas, UTF-8, com cabeçalho
df_hsp = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("encoding", "UTF-8") \
    .option("sep", ",") \
    .option("quote", "\"") \
    .option("escape", "\"") \
    .option("multiLine", "true") \
    .option("ignoreLeadingWhiteSpace", "true") \
    .option("ignoreTrailingWhiteSpace", "true") \
    .load(f"file:{PATH_HSP.replace('/Workspace', '/Workspace')}")
df_hsp = df_hsp.withColumn("FONTE", lit("HSP"))

# Verificar schema e amostra dos dados carregados
print("📋 Schema PSC:")
df_psc.printSchema()
print("\n📄 Amostra PSC (3 registros):")
display(df_psc.limit(3))

print("\n📋 Schema HSP:")
df_hsp.printSchema()
print("\n📄 Amostra HSP (3 registros):")
display(df_hsp.limit(3))

# Contar antes de unificar
count_psc = df_psc.count()
count_hsp = df_hsp.count()

# Unificar
df_bronze = df_psc.union(df_hsp)

# Adicionar timestamp de processamento
df_bronze = df_bronze.withColumn("DT_PROCESSAMENTO", current_timestamp())

count_bronze = df_bronze.count()
print(f"📊 Dados Bronze:")
print(f"   Total PSC: {count_psc:,}")
print(f"   Total HSP: {count_hsp:,}")
print(f"   Total Unificado: {count_bronze:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.2. Visualizar Schema e Amostra

# COMMAND ----------

print("📋 Schema da tabela Bronze:")
df_bronze.printSchema()

print("\n📄 Amostra (5 registros):")
display(df_bronze.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 6.3. Salvar Tabela Bronze

# COMMAND ----------

# Salvar como Delta
df_bronze.write.format("delta").mode("overwrite").saveAsTable(TABELA_BRONZE)

print(f"✅ Tabela Bronze salva: {TABELA_BRONZE}")
print(f"   Total de registros: {count_bronze:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. ETAPA SILVER - Buscar Achados nos Laudos

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.1. Criar Estrutura de Busca

# COMMAND ----------

# Mapeamento dos Termos de Busca (estrutura Python)
search_terms_list = []

for termo in achados:
    canonical = termo
    
    # 1. Divide o termo em "palavras-chave" (lógica E)
    #    Ex: "HEMATOMA SUBDURAL AGUDO" -> ["HEMATOMA", "SUBDURAL", "AGUDO"]
    words = re.split(r'[ \t]+', termo)
    
    keyword_regex_list = []
    for w in words:
        rx = build_keyword_regex(w)
        if rx:  # Adiciona apenas se não for uma stop-word
            keyword_regex_list.append(rx)
    
    # Adiciona a estrutura se ela tiver palavras-chave válidas
    if keyword_regex_list:
        search_terms_list.append({
            "canonical": canonical,
            "keywords": keyword_regex_list
        })

print(f"✅ Estrutura de busca criada com {len(search_terms_list)} termos")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.2. Aplicar Busca nos Laudos

# COMMAND ----------

# Carregar Bronze
df_laudos = spark.table(TABELA_BRONZE)

# Normalizar o texto do laudo
df_laudos = df_laudos.withColumn(
    "DS_LAUDO_NORMALIZADO",
    normalize_udf(col("DS_LAUDO_MEDICO"))
)

# Função Python para buscar achados no laudo normalizado
def buscar_achados(laudo_norm):
    """
    Busca todos os achados que estão presentes no laudo.
    Retorna lista de strings com os achados encontrados.
    """
    if laudo_norm is None or laudo_norm == "":
        return []
    
    achados_encontrados = []
    
    for termo_info in search_terms_list:
        canonical = termo_info["canonical"]
        keyword_regex_list = termo_info["keywords"]
        
        # Verifica se TODAS as palavras-chave estão presentes (lógica E)
        todas_presentes = True
        for keyword_regex in keyword_regex_list:
            if not re.search(keyword_regex, laudo_norm):
                todas_presentes = False
                break
        
        if todas_presentes:
            achados_encontrados.append(canonical)
    
    return achados_encontrados

# Registrar UDF
buscar_achados_udf = udf(buscar_achados, ArrayType(StringType()))

# Aplicar busca para cada laudo
df_silver = df_laudos.withColumn(
    "ACHADOS_ENCONTRADOS",
    buscar_achados_udf(col("DS_LAUDO_NORMALIZADO"))
)

# Filtrar apenas laudos com achados
df_silver = df_silver.filter(size(col("ACHADOS_ENCONTRADOS")) > 0)

# Extrair lista de achados como string
df_silver = df_silver.withColumn(
    "LISTA_ACHADOS",
    concat_ws("; ", col("ACHADOS_ENCONTRADOS"))
)

# Contar quantos achados
df_silver = df_silver.withColumn(
    "QTD_ACHADOS",
    size(col("ACHADOS_ENCONTRADOS"))
)

# Criar ACCESSION_NUMBER (concatenação de CD_ATENDIMENTO + CD_OCORRENCIA + CD_ORDEM)
df_silver = df_silver.withColumn(
    "ACCESSION_NUMBER",
    concat(
        coalesce(col("CD_ATENDIMENTO").cast("string"), lit("")),
        coalesce(col("CD_OCORRENCIA").cast("string"), lit("")),
        coalesce(col("CD_ORDEM").cast("string"), lit(""))
    )
)

print(f"✅ Busca aplicada!")
count_silver = df_silver.count()
print(f"   Laudos com achados: {count_silver:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.3. Visualizar Resultados

# COMMAND ----------

print("📊 Estatísticas:")
df_silver.groupBy("QTD_ACHADOS").count().orderBy("QTD_ACHADOS").show()

print("\n📋 Distribuição por Fonte:")
df_silver.groupBy("FONTE").count().show()

print("\n📄 Amostra de resultados:")
display(
    df_silver.select(
        "CD_PACIENTE",
        "ACCESSION_NUMBER",
        "FONTE",
        "QTD_ACHADOS",
        "LISTA_ACHADOS",
        "DS_LAUDO_MEDICO"
    ).limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.4. Salvar Tabela Silver

# COMMAND ----------

# Selecionar colunas finais
df_silver_final = df_silver.select(
    "CD_PACIENTE",
    "ACCESSION_NUMBER",
    "DS_LAUDO_MEDICO",
    "FONTE",
    "QTD_ACHADOS",
    "LISTA_ACHADOS",
    "DS_LAUDO_NORMALIZADO"
).withColumn("DT_PROCESSAMENTO", current_timestamp())

# Deletar tabela silver existente se houver
try:
    spark.sql(f"DROP TABLE IF EXISTS {TABELA_SILVER}")
    print(f"🗑️  Tabela Silver anterior deletada: {TABELA_SILVER}")
except Exception as e:
    print(f"ℹ️  Nenhuma tabela anterior encontrada ou erro ao deletar: {e}")

# Salvar como Delta
df_silver_final.write.format("delta").mode("overwrite").saveAsTable(TABELA_SILVER)

count_silver_final = df_silver_final.count()
print(f"✅ Tabela Silver salva: {TABELA_SILVER}")
print(f"   Total de registros: {count_silver_final:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Exportar CSV

# COMMAND ----------

# Selecionar apenas CD_PACIENTE e DS_LAUDO_MEDICO para CSV
df_export = df_silver_final.select(
    "CD_PACIENTE",
    "DS_LAUDO_MEDICO"
)

# Converter para Pandas e salvar
df_export_pandas = df_export.toPandas()
df_export_pandas.to_csv(PATH_OUTPUT_CSV.replace("/Workspace", "/dbfs/Workspace"), index=False)

print(f"✅ CSV exportado: {PATH_OUTPUT_CSV}")
print(f"   Total de linhas: {len(df_export_pandas):,}")
print(f"\n📄 Preview:")
print(df_export_pandas.head(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Resumo Final

# COMMAND ----------

print("=" * 80)
print("📊 RESUMO DO PROCESSAMENTO")
print("=" * 80)

# Bronze
total_bronze = spark.table(TABELA_BRONZE).count()
print(f"\n✅ BRONZE: {TABELA_BRONZE}")
print(f"   Total de laudos: {total_bronze:,}")

# Silver
df_silver_resumo = spark.table(TABELA_SILVER)
total_silver = df_silver_resumo.count()
print(f"\n✅ SILVER: {TABELA_SILVER}")
print(f"   Laudos com achados: {total_silver:,}")
print(f"   Taxa de achados: {(total_silver/total_bronze*100):.2f}%")

# Por fonte
print(f"\n📋 Distribuição por Fonte:")
df_silver_resumo.groupBy("FONTE").agg(
    count("*").alias("TOTAL"),
    sum("QTD_ACHADOS").alias("TOTAL_ACHADOS")
).show()

# Top achados
print(f"\n🔍 Top 10 Achados mais frequentes:")
df_achados_exploded = df_silver_resumo.select(
    explode(split(col("LISTA_ACHADOS"), "; ")).alias("ACHADO")
)
df_achados_exploded.groupBy("ACHADO").count().orderBy(col("count").desc()).show(10)

print(f"\n✅ CSV Final: {PATH_OUTPUT_CSV}")
print(f"   Total de linhas exportadas: {len(df_export_pandas):,}")

print("\n" + "=" * 80)
print("✅ PROCESSAMENTO CONCLUÍDO COM SUCESSO!")
print("=" * 80)

