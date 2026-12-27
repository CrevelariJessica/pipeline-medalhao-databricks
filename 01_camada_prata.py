# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from delta.tables import DeltaTable

# ==========================================================
# 1. PRATA: CONVENIOS
# ==========================================================
df_conv_bronze = spark.read.table("bronze.convenios")

df_conv_prata = (
    df_conv_bronze
    .dropDuplicates(["COD_CONVENIO_MAE"])
    .withColumn("CON_STATUS", F.upper(F.trim(F.col("CON_STATUS"))))
    .withColumn("CATEGORIA", F.trim(F.col("CATEGORIA")))
    .withColumn("DATA_PROCESSAMENTO_PRATA", F.current_timestamp())
)

df_conv_prata.write.format("delta").mode("overwrite").saveAsTable("prata.convenios")
print(f"prata.convenios salva com {df_conv_prata.count()} linhas (duplicatas removidas).")


# ==========================================================
# 2. PRATA: VALORES FIXOS (Limpando R$ e vírgula)
# ==========================================================
df_val_bronze = spark.read.table("bronze.nt_valores_fixos")

df_val_prata = (
    df_val_bronze
    .dropDuplicates(["ID_NT_VALOR_FIXO"])
    .withColumn(
        "CUSTO_LINHA",
        F.regexp_replace(F.regexp_replace(F.col("CUSTO_LINHA"), r"R\$\s*", ""), ",", ".")
        .cast(DecimalType(18, 2))
    )
    .withColumn(
        "CUSTO_VALOR_MIN",
        F.regexp_replace(F.regexp_replace(F.col("CUSTO_VALOR_MIN"), r"R\$\s*", ""), ",", ".")
        .cast(DecimalType(18, 2))
    )
    .withColumn("ATIVO", F.when(F.upper(F.trim(F.col("ATIVO"))) == "S", True).otherwise(False))
    .withColumn("DATA_PROCESSAMENTO_PRATA", F.current_timestamp())
)

df_val_prata.write.format("delta").mode("overwrite").saveAsTable("prata.nt_valores_fixos")
print(f"prata.nt_valores_fixos salva com {df_val_prata.count()} linhas.")


# ==========================================================
# 3. PRATA: CALCULOS DECLARACAO (Datas com try_to_date + MERGE)
# ==========================================================
df_calc_bronze = spark.read.table("bronze.calculos_declaracao")

df_calc_prata = (
    df_calc_bronze
    .dropDuplicates(["ID_CALCULO"])
    .withColumn("DATA_REFERENCIA", F.try_to_date(F.col("DATA_REFERENCIA"), "yyyy-MM-dd"))
    # try_to_date retorna NULL se o formato não bater, permitindo o coalesce testar o próximo
    .withColumn(
        "DATA_RECEBIMENTO_NOTA",
        F.coalesce(
            F.try_to_date(F.col("DATA_RECEBIMENTO_NOTA"), "yyyy-MM-dd"),
            F.try_to_date(F.col("DATA_RECEBIMENTO_NOTA"), "dd/MM/yyyy")
        )
    )
    .withColumn(
        "DATA_ENVIO_NOTA",
        F.coalesce(
            F.try_to_date(F.col("DATA_ENVIO_NOTA"), "yyyy-MM-dd"),
            F.try_to_date(F.col("DATA_ENVIO_NOTA"), "dd/MM/yyyy")
        )
    )
    .withColumn("TIPO_DECLARACAO", F.upper(F.trim(F.col("TIPO_DECLARACAO"))))
    .withColumn("SITUACAO", F.upper(F.trim(F.col("SITUACAO"))))
    .withColumn("DATA_PROCESSAMENTO_PRATA", F.current_timestamp())
)

# Primeira carga cria a tabela; nas próximas, usa MERGE INTO para evitar duplicatas
if not spark.catalog.tableExists("prata.calculos_declaracao"):
    df_calc_prata.write.format("delta").mode("overwrite").saveAsTable("prata.calculos_declaracao")
    print(f"prata.calculos_declaracao criada com {df_calc_prata.count()} linhas.")
else:
    delta_calc = DeltaTable.forName(spark, "prata.calculos_declaracao")
    (
        delta_calc.alias("target")
        .merge(
            df_calc_prata.alias("source"),
            "target.ID_CALCULO = source.ID_CALCULO"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print("prata.calculos_declaracao atualizada via MERGE INTO (idempotente).")


# ==========================================================
# 4. PRATA: CALCULO FORMULAS + QUARENTENA DE ERROS
# ==========================================================
df_form_bronze = spark.read.table("bronze.calculo_formulas")

df_form_limpo = (
    df_form_bronze
    .dropDuplicates(["ID_CALCULO_FORMULA"])
    .withColumn("VALOR_RESULTADO", F.col("VALOR_RESULTADO").cast(DecimalType(18, 4)))
    .withColumn("DATA_PROCESSAMENTO_PRATA", F.current_timestamp())
)

# Separa o que foi calculado com sucesso do que deu erro (quarentena)
df_form_validas = df_form_limpo.filter(F.col("CALCULADA_COM_SUCESSO") == True)
df_form_erros = df_form_limpo.filter(F.col("CALCULADA_COM_SUCESSO") == False)

df_form_validas.write.format("delta").mode("overwrite").saveAsTable("prata.calculo_formulas")
df_form_erros.write.format("delta").mode("overwrite").saveAsTable("prata.formulas_erros_quarentena")

print(f"prata.calculo_formulas salva com {df_form_validas.count()} linhas válidas.")
print(f"prata.formulas_erros_quarentena salva com {df_form_erros.count()} linhas com erro para análise.")