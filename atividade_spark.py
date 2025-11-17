
# a linha abaixo importa a classe sparkSession do modulo pySpark.sql
# No python a palavra chave "from" é usado para indicar de onde vamos trazer algo.
# Aqui em baixo estamos dizendo: do modulo pyspark.sql traga "import" apenas a sparkSession.
# o SparkSession é uma classe fundamental para trabalhar com spark no pySpark ele é como a porta de entrada para usar todas as funcoes do spark
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count

# agora importamos 2 functions:avg(para calcular a media) e count(para contar registros)
# essas funcoes ficam dentro do modulo pyspark.sql.functions
# elas permitem que façamos calculos diretamente em colunas de tabelas do spark.

spark = SparkSession.builder.appName("AnaliseHousing").getOrCreate()

# aqui criamos a variavel chamada spark, poderiamos dar outro nome,
# porem é uma convençao mundial chamar essa variavel de spark,
# para deixar o codigo claro e padronizado
# sparkSession.build inicia uma sessao do spark
# o metodo appName define um nome para nossa aplicaçao; Isso ser para identificaçao
# nos logs e em ambientes distribuidos, mas aqui é apenas ilustrativo
# por fim, getOrCreate(cria a sessao se ela ainda nao existir ou reutliza uma ja existente, evitando erros de duplicaçao)

df = spark.read.csv("housing.csv", header=True, inferSchema=True)

# aqui usamos a variavel spark para acessar o metodo read, que é responsavel por ler arquivos
# estamos lendo um arquivo no formato csv, por isso usamos read.csv
# o parametro housing.csv é o nome do arquivo, ele precisa esta na mesma pasta que este codigo
# o header=True indica que a primeira linha do arquivo contem os nomes da coluna
# o inferSchema=True faz o spark tentar adivinhar automaticamente os tipos(numero, texto, etc), 
# ao inves de tratar tudo como texto
 
df.limit(5).toPandas().to_csv("amostra_5_linhas.csv", index=False)

# aqui pegamos somente as 5 primeiras linhas do dataframe usando limit() 
# df é uma estrutura parecida com uma tabela de banco de dados
# toPandas() converte dataframe do spark em um dataframe do pandas que é mais facil de salvar em csv localmente
# .to_csv(salva o resultado em um novo arquivo chamado "amostra_5_linhas")
# index=false significa que nao adicionaremos numeracao de linhas no final


resultados = df.groupBy("ocean_proximity").agg(
    count("*").alias("total_casas"),
    avg("median_house_value").alias("media_valor_casas")
)

# aqui fazemos umas operaçao de agrupamento usando groupBy
# vamos agrupar os registros pela coluna (ocean_proximity)
# depois usamos .agg para aplicar funçoes agregadoras, no caso count e avg
# count("*") conta quantos registros existem em cada grupo
# avg("media_house_value") calcula a media dos valores medianos de casas por grupos
# alias serve para dar nomes mais claros as colunas

resultados.toPandas().to_csv("resultados_analise.csv", index=False)

# convertendo o resultado para pandas pra salvar em csv
# este arquivo mostrará quantas casas existem em cada tipo de proximidade
# e o valor medio das casas nestes locais


media_geral = df.agg(avg("median_house_value")).first()[0]

# aqui calculamos a media geral de valores das casas no dataset inteiro
# df.agg realiza uma agregacao sobre todo o dataframe
# o first obtem o primeiro valor da primeira linha retornada
# ja que o resultado vem em formato estruturado

total_registros = df.count()

# aqui contamos quantos registros(linhas) existem no dataset

with open("resumo.txt", "w") as f:
    # agora abrimos um arquivo de texto chamado resumo.txt em modo de escrita(w)
    # com o as f renomeamos o open("resumo.txt")
    f.write(f"Total de registros: {total_registros}\n")
    # usamos write() para escrever duas linhas total_registros e media_geral 
    f.write(f"Média geral de valores das casas: {media_geral:.2f}\n")

spark.stop()
#esta linha encerra a sessao spark
# eh como "desligar o motor" apos terminar o trabalho
