# Databricks notebook source
import random
from datetime import datetime, timedelta
from pyspark.sql import functions as F

# Garante semente fixa para os dados sempre saírem iguais se você rodar de novo
random.seed(42)

# ==========================================
# 1. CONVENIOS (TB_CONVENIOS + EMPRESAS)
# ==========================================
empresas = [
    (1, "Alpha Serviços S.A.", "11.222.333/0001-44"),
    (2, "Beta Logística Ltda", "22.333.444/0001-55"),
    (3, "Gama Soluções Tech", "33.444.555/0001-66"),
    (4, "Delta Indústria e Comércio", "44.555.666/0001-77"),
]

categorias = ["Folha Pagamento", "Consignado", "Benefícios", "Serviços Gerais"]
situacoes = ["ATIVO", "Ativo", "ativo ", "INATIVO", "BLOQUEADO"]

dados_convenios = []
for i in range(1, 51):
    cod_mae = f"CONV-{i:04d}"
    emp = random.choice(empresas)
    cat = random.choice(categorias)
    nome = f"Convênio {cat} {i}"
    agencia = f"{random.randint(100, 9999):04d}"
    cnpj = f"{random.randint(10,99)}.{random.randint(100,999)}.{random.randint(100,999)}/0001-{random.randint(10,99)}"
    status = random.choice(situacoes)
    dados_convenios.append((cod_mae, emp[0], emp[1], emp[2], nome, agencia, cnpj, cat, status))

# Injeta 2 linhas duplicadas de propósito
dados_convenios.append(dados_convenios[0])
dados_convenios.append(dados_convenios[5])

df_convenios = spark.createDataFrame(
    dados_convenios,
    ["COD_CONVENIO_MAE", "ID_EMPRESA", "NOME_EMPRESA", "CNPJ_EMPRESA",
     "NOME_CONVENIO", "AGENCIA", "CNPJ", "CATEGORIA", "CON_STATUS"]
).withColumn("DATA_INGESTAO", F.current_timestamp())

df_convenios.write.format("delta").mode("overwrite").saveAsTable("bronze.convenios")
print(f"bronze.convenios criada com {df_convenios.count()} linhas.")


# ==========================================
# 2. VALORES FIXOS (TB_NT_VALORES_FIXOS)
# ==========================================
dados_valores_fixos = []
for i in range(1, 51):
    cod_mae = f"CONV-{i:04d}"
    # Mistura formato limpo e formato "sujo" com R$ e vírgula (erro proposital)
    if i % 5 == 0:
        custo_linha = f"R$ {random.uniform(0.10, 2.50):.2f}".replace(".", ",")
        custo_min = f"R$ {random.randint(500, 5000)},00"
    else:
        custo_linha = f"{random.uniform(0.10, 2.50):.2f}"
        custo_min = f"{random.randint(500, 5000)}.00"
    
    perc_retorno = round(random.uniform(0.005, 0.05), 4)
    dados_valores_fixos.append((i, cod_mae, custo_linha, custo_min, perc_retorno, "S" if i % 10 != 0 else "N"))

df_valores = spark.createDataFrame(
    dados_valores_fixos,
    ["ID_NT_VALOR_FIXO", "COD_CONVENIO_MAE", "CUSTO_LINHA", "CUSTO_VALOR_MIN", "CUSTO_PERC_ARQ_RETORNO", "ATIVO"]
).withColumn("DATA_INGESTAO", F.current_timestamp())

df_valores.write.format("delta").mode("overwrite").saveAsTable("bronze.nt_valores_fixos")
print(f"bronze.nt_valores_fixos criada com {df_valores.count()} linhas.")


# ==========================================
# 3. CALCULOS DECLARACAO (TB_CALCULOS_DECLARACAO)
# ==========================================
dados_calculos = []
data_base = datetime(2026, 1, 1)
modelos = ["MOD_PADRAO_NF", "MOD_CONSIGNADO_V2", "MOD_FATURA_CORPORATIVA"]
tipos_doc = ["NF", "FATURA", "nf "]
situacoes_calc = ["REGISTRADO", "RASCUNHO", "CANCELADO"]

for id_calc in range(1, 2001):
    cod_mae = f"CONV-{random.randint(1, 50):04d}"
    mes_offset = random.randint(0, 11)
    dt_ref = data_base + timedelta(days=30 * mes_offset)
    dt_rec = dt_ref + timedelta(days=random.randint(1, 10))
    prazo = random.randint(1, 12)
    dt_env = dt_rec + timedelta(days=prazo)
    
    # Mistura formatos de data propositalmente (YYYY-MM-DD e DD/MM/YYYY)
    if id_calc % 7 == 0:
        str_rec = dt_rec.strftime("%d/%m/%Y")
        str_env = dt_env.strftime("%d/%m/%Y")
    else:
        str_rec = dt_rec.strftime("%Y-%m-%d")
        str_env = dt_env.strftime("%Y-%m-%d")
        
    str_ref = dt_ref.strftime("%Y-%m-01")
    tipo_doc = random.choice(tipos_doc)
    num_doc = f"DOC-{random.randint(10000, 99999)}"
    sit = random.choices(situacoes_calc, weights=[80, 12, 8])[0]
    modelo = random.choice(modelos)
    versao = random.choice([1, 2, 3])
    
    qtd_total = 4
    qtd_calc = random.choices([4, 3, 2], weights=[85, 10, 5])[0]
    qtd_nao_calc = qtd_total - qtd_calc
    qtd_aprov = random.randint(0, qtd_calc)
    qtd_reprov = qtd_calc - qtd_aprov
    div = True if qtd_reprov > 0 or qtd_nao_calc > 0 else False
    
    dados_calculos.append((
        id_calc, cod_mae, str_ref, tipo_doc, num_doc, sit,
        str_rec, str_env, prazo, modelo, versao,
        qtd_total, qtd_calc, qtd_nao_calc, qtd_aprov, qtd_reprov, div
    ))

# Injeta 5 duplicatas de propósito
dados_calculos.extend(dados_calculos[:5])

df_calculos = spark.createDataFrame(
    dados_calculos,
    ["ID_CALCULO", "COD_CONVENIO_MAE", "DATA_REFERENCIA", "TIPO_DECLARACAO",
     "NUMERO_DOCUMENTO", "SITUACAO", "DATA_RECEBIMENTO_NOTA", "DATA_ENVIO_NOTA",
     "PRAZO_DIAS_UTEIS", "NOME_MODELO_SNAPSHOT", "NUM_VERSAO_SNAPSHOT",
     "QTD_FORMULAS_TOTAL", "QTD_FORMULAS_CALCULADAS", "QTD_FORMULAS_NAO_CALCULADAS",
     "QTD_CRITERIOS_APROVADOS", "QTD_CRITERIOS_REPROVADOS", "POSSUI_DIVERGENCIA"]
).withColumn("DATA_INGESTAO", F.current_timestamp())

df_calculos.write.format("delta").mode("overwrite").saveAsTable("bronze.calculos_declaracao")
print(f"bronze.calculos_declaracao criada com {df_calculos.count()} linhas.")


# ==========================================
# 4. CALCULO FORMULAS (TB_CALCULO_FORMULAS)
# ==========================================
nomes_formulas = [
    ("Custo por Linha", "R$"),
    ("Valor Mínimo Contratual", "R$"),
    ("Taxa Arquivo Retorno", "%"),
    ("Conferência Valor Total NF", "R$"),
]

dados_formulas = []
id_cf = 1
for id_calc in range(1, 2001):
    for nome_f, tipo_res in nomes_formulas:
        sucesso = random.choices([True, False], weights=[92, 8])[0]
        if sucesso:
            status_exec = "CALCULADA"
            valor_res = round(random.uniform(100.0, 25000.0), 2) if tipo_res == "R$" else round(random.uniform(0.01, 0.05), 4)
            criterio_aprov = random.choices([True, False], weights=[85, 15])[0]
            retorno_crit = "CORRETO" if criterio_aprov else "INCORRETO"
            motivo_nao_exec = None
        else:
            status_exec = "NAO_CALCULADA"
            valor_res = None
            criterio_aprov = False
            retorno_crit = "PENDENTE"
            motivo_nao_exec = random.choice(["Campo obrigatório ausente", "Dependência bloqueada", "Erro de divisão por zero"])
            
        dados_formulas.append((
            id_cf, id_calc, nome_f, tipo_res, status_exec,
            sucesso, valor_res, motivo_nao_exec, criterio_aprov, retorno_crit
        ))
        id_cf += 1

df_formulas = spark.createDataFrame(
    dados_formulas,
    ["ID_CALCULO_FORMULA", "ID_CALCULO", "NOME_FORMULA_SNAPSHOT", "TIPO_RESULTADO_SNAPSHOT",
     "STATUS_EXECUCAO", "CALCULADA_COM_SUCESSO", "VALOR_RESULTADO",
     "MOTIVO_NAO_EXECUCAO", "CRITERIO_APROVADO", "RETORNO_CRITERIO"]
).withColumn("DATA_INGESTAO", F.current_timestamp())

df_formulas.write.format("delta").mode("overwrite").saveAsTable("bronze.calculo_formulas")
print(f"bronze.calculo_formulas criada com {df_formulas.count()} linhas.")