use polars::{datatypes::DataType, prelude::*};
use std::ops::Neg;

use crate::{
    ExprExtension, JoinResult, LazyFrameExtension, RateioDosCreditos, Side::Left,
    ToLiteralListExpr, argumentos_de_uniao, cfop_de_exportacao_expansivo,
    cfop_de_exportacao_restritivo, coluna, cst_50_a_66, cst_de_receita_bruta, csts,
    csts_nao_tributados, entrada_de_credito, get_cnpj_base_expr, operacoes_de_ajustes_ou_descontos,
    operacoes_de_saida, receita_bruta_cumulativa, receita_bruta_nao_cumulativa, receita_nao_nula,
    saida_de_receita_bruta,
};

const SMALL_VALUE: f64 = 0.0001; // 4 casas decimais

pub fn obter_consolidacao_nat(dataframe: &DataFrame, auditar: bool) -> JoinResult<DataFrame> {
    let union_args = argumentos_de_uniao();

    let lazyframe: LazyFrame = dataframe.clone().lazy();

    let lazyframe: LazyFrame = selecionar_colunas_apos_filtros(lazyframe, auditar)?;

    let lazyframe: LazyFrame = groupby_and_agg_values(lazyframe)?;

    let lazyframe: LazyFrame = replicar_linha_de_soma_da_receita(lazyframe)?;

    let lazyframe: LazyFrame = ratear_bc_dos_creditos_conforme_receita_segregada(lazyframe)?;

    let lazyframe: LazyFrame = analisar_operacoes_de_saida(lazyframe, auditar, union_args)?;

    let lazyframe: LazyFrame = remover_colunas_temporarias(lazyframe)?;

    let lazyframe: LazyFrame = adicionar_valores_trimestrais(lazyframe, union_args)?;

    let lazyframe: LazyFrame = adicionar_linhas_de_soma_da_bc_dos_creditos(lazyframe, union_args)?;

    let lazyframe: LazyFrame = adicionar_linhas_de_apuracao_de_pis(lazyframe, union_args)?;

    let lazyframe: LazyFrame = adicionar_linhas_de_apuracao_de_cofins(lazyframe, union_args)?;

    let lazyframe: LazyFrame = adicionar_linhas_credito_apos_descontos(lazyframe, union_args)?;

    let lazyframe: LazyFrame = adicionar_bc_dos_creditos_valor_total(lazyframe, union_args)?;

    let lazyframe: LazyFrame = adicionar_saldo_passivel_de_ressarcimento(lazyframe, union_args)?;

    let lazyframe: LazyFrame = formatar_valores(lazyframe);

    let lazyframe: LazyFrame = ordenar_linhas(lazyframe)?;

    let lazyframe: LazyFrame = rename_columns(lazyframe)?;

    Ok(lazyframe.collect()?)
}

/// Reter apenas as colunas de interesse.
///
/// Em seguida, aplicar filtros.
fn selecionar_colunas_apos_filtros(lazyframe: LazyFrame, auditar: bool) -> JoinResult<LazyFrame> {
    let cod: &str = coluna(Left, "cod_cred"); // "Código do Tipo de Crédito"
    let tcr: &str = coluna(Left, "tipo_cred"); // "Tipo de Crédito"
    let cst: &str = coluna(Left, "cst"); // "Código de Situação Tributária (CST)"
    let nat: &str = coluna(Left, "natureza"); // "Natureza da Base de Cálculo dos Créditos"
    let reg: &str = coluna(Left, "registro"); // "Registro"
    let top: &str = coluna(Left, "tipo_operacao"); // "Tipo de Operação"
    let val: &str = coluna(Left, "valor_item"); // "Valor Total do Item"
    let contribuinte_cnpj: &str = coluna(Left, "contribuinte_cnpj"); // "CNPJ dos Estabelecimentos do Contribuinte"

    // Tipo de Operação: 1 a 7, tal que:
    // 1: Entrada; 2: Saída; 3: Ajuste de Acréscimo; 4: Ajuste de Redução;
    // 5: Desconto da Contribuição Apurada no Próprio Período;
    // 6: Desconto Efetuado em Período Posterior; 7: Detalhamento.
    let operacoes_desejadas: Expr = col(top).is_not_null().and(col(top).neq(lit(7)));

    // Definição da condição para identificar Devolução de Vendas (item 12)
    // Natureza: '12 - Devolução de Vendas Sujeitas à Incidência Não-Cumulativa'
    let devolucoes_de_vendas: Expr = col(nat).is_not_null().and(col(nat).eq(lit(12)));

    // Selecionar colunas nesta ordem
    let selected: [Expr; 19] = [
        col("CNPJ Base"),
        col("Ano do Período de Apuração"),
        col("Trimestre do Período de Apuração"),
        col("Mês do Período de Apuração"),
        col(top),
        col(cod),
        col(tcr),
        col(cst),
        col(reg),
        col("Código Fiscal de Operações e Prestações (CFOP)"),
        col("Código NCM"),
        col("Alíquota de PIS/PASEP (em percentual)"),
        col("Alíquota de COFINS (em percentual)"),
        col(nat),
        col("Valor da Base de Cálculo das Contribuições"),
        col(val),
        col("RecBrutaNCumulativa"),
        col("RecBrutaCumulativa"),
        col("RecBrutaTotal"),
    ];

    let lazy_filtered: LazyFrame = lazyframe
        .filter(operacoes_desejadas)
        .filter(
            entrada_de_credito()?
                .or(saida_de_receita_bruta()?)
                .or(operacoes_de_ajustes_ou_descontos()?),
        )
        .with_columns([
            when(receita_bruta_nao_cumulativa()?)
                .then(lit(true))
                .otherwise(lit(false))
                .cast(DataType::Boolean)
                .alias("RecBrutaNCumulativa"),
            when(receita_bruta_cumulativa()?)
                .then(lit(true))
                .otherwise(lit(false))
                .cast(DataType::Boolean)
                .alias("RecBrutaCumulativa"),
            when(saida_de_receita_bruta()?)
                .then(lit(true))
                .otherwise(lit(false))
                .cast(DataType::Boolean)
                .alias("RecBrutaTotal"),
        ])
        .with_columns([
            // 1. Correção de CST: Natureza 12 -> CST 50 (se auditar for true)
            // Regra de Auditoria: Qualquer CST sob a Natureza 12 é convertido para CST 50
            when(devolucoes_de_vendas.clone().and(lit(auditar)))
                .then(lit(50))
                .otherwise(col(cst))
                .cast(DataType::Int64)
                .alias(cst),
            // 2. Correção de Código de Tipo de Crédito: Natureza 12 -> Código 101 (se auditar for true)
            when(
                devolucoes_de_vendas
                    .and(col(cod).is_not_null())
                    .and(col(cod).neq(lit(101)))
                    .and(lit(auditar)),
            )
            .then(lit(101))
            .otherwise(col(cod))
            .cast(DataType::Int64)
            .alias(cod),
        ])
        /*
        .with_columns([
            // 1. Correção de CST: Natureza 01 -> CST 50 (se auditar for true)
            // Regra de Auditoria: Qualquer CST sob a Natureza 01 é convertido para CST 50
            when(bens_para_revenda.clone().and(lit(auditar)))
                .then(lit(50))
                .otherwise(col(cst))
                .cast(DataType::Int64)
                .alias(cst),
            // 2. Correção de Código de Tipo de Crédito: Natureza 01 -> Código 101 (se auditar for true)
            when(
                bens_para_revenda
                    .and(col(cod).is_not_null())
                    .and(col(cod).neq(101))
                    .and(lit(auditar)),
            )
            .then(lit(101))
            .otherwise(col(cod))
            .cast(DataType::Int64)
            .alias(cod),
        ])
        */
        /*
        // Correção: CST 9 && Registro C170 --> "valor_item" = 0.0
        .with_column(
            //when(col(cst).eq(9).and(registros_selecionados).and(lit(auditar)))
            when(col(cst).eq(9).and(registros_selecionados))
                .then(lit(0.0))
                .otherwise(col(val))
                .cast(DataType::Float64)
                .alias(val),
        )
        */
        /*
        // Crédito 'Presumido da Agroindústria'
        // Correção de CST: XX -> 61
        .with_column(
            when(
                col(cst)
                    .neq(61)
                    .and(col(tcr).eq(6)) // Presumido da Agroindústria
                    .and(lit(auditar)),
            )
            .then(lit(61))
            .otherwise(col(cst))
            .cast(DataType::Int64)
            .alias(cst),
        )
        // Correção de 'Código do Tipo de Crédito': 106 -> 206
        .with_column(
            when(col(cod).eq(106).and(lit(auditar)))
                .then(lit(206))
                .otherwise(col(cod))
                .cast(DataType::Int64)
                .alias(cod),
        )
        */
        .with_column(get_cnpj_base_expr(contribuinte_cnpj).alias("CNPJ Base"))
        .select(&selected)
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_filtered)
}

/// Distribuir valores de Ajustes e Descontos nas colunas correspondentes
fn transferir_valores(column_number: i64, receita: &str) -> Expr {
    let codigo_do_credito: &str = coluna(Left, "cod_cred"); // "Código do Tipo de Crédito"

    // De acordo com 4.3.6 – Tabela Código de Tipo de Crédito
    // when(col("Código do Tipo de Crédito").is_in(lit(range)))
    when(
        col(codigo_do_credito).is_not_null().and(
            col(codigo_do_credito)
                .floor_div(lit(100))
                .eq(lit(column_number)),
        ),
    )
    .then(col("Valor Total do Item"))
    .otherwise(lit(NULL))
    .cast(DataType::Float64)
    .alias(receita)
}

fn analisar_natureza_da_bc() -> PolarsResult<Expr> {
    let natureza: &str = coluna(Left, "natureza");

    // Anular código se CST não pertencer ao intervalo [50, 66].
    let expr = when(cst_50_a_66()?)
        .then(col(natureza))
        .otherwise(lit(NULL))
        .cast(DataType::Int64)
        .alias(natureza);

    Ok(expr)
}

fn groupby_and_agg_values(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let reg: &str = coluna(Left, "registro");
    let top: &str = coluna(Left, "tipo_operacao");
    let valor_item: &str = coluna(Left, "valor_item"); // "Valor Total do Item"
    let valor_bc: &str = coluna(Left, "valor_bc"); // "Valor da Base de Cálculo das Contribuições"

    let range_a: [u32; 4] = [1, 2, 3, 5]; // RBNC_Tributada
    let range_b: [u32; 5] = [4, 6, 7, 9, 49]; // RBNC_NTributada or RBNC_Exportação
    let range_c: [u32; 1] = [8]; // RBNC_NTributada or RBNC_Exportação

    // 1. RbnTrmi: Apenas CSTs 1, 2, 3, 5
    let filter_a = csts(range_a)?;

    // 2. RbnNtmi (Não Tributada no Mercado Interno):
    // - CSTs 4, 6, 7, 9, 49 quando NÃO atenderem ao critério de exportação restritivo
    // - OU CST 8 quando NÃO atender ao critério de exportação expansivo
    let filter_b = csts(range_b)?
        .and(cfop_de_exportacao_restritivo()?.not())
        .or(csts(range_c)?.and(cfop_de_exportacao_expansivo()?.not()));

    // 3. RbnExpo (Receita de Exportação):
    // - CSTs 4, 6, 7, 9, 49 quando atenderem ao critério de exportação restritivo
    // - OU CST 8 quando atender ao critério de exportação expansivo
    let filter_c = csts(range_b)?
        .and(cfop_de_exportacao_restritivo()?)
        .or(csts(range_c)?.and(cfop_de_exportacao_expansivo()?));

    let condition_a = filter_a.or(col("RBNC_Tributada").is_not_null());
    let condition_b = filter_b.or(col("RBNC_NTributada").is_not_null());
    let condition_c = filter_c.or(col("RBNC_Exportação").is_not_null());

    let condition_d = col("RecBrutaNCumulativa").or(operacoes_de_ajustes_ou_descontos()?);
    let condition_e = col("RecBrutaCumulativa");
    let condition_f = col("RecBrutaTotal").or(operacoes_de_ajustes_ou_descontos()?);

    let series = Series::new(reg.into(), ["M100", "1100"]);
    let literal_series: Expr = series.to_list_expr()?;

    let registros_selecionados = col(reg).is_in(literal_series, true);

    let lazy_groupby: LazyFrame = lazyframe
        .with_columns([
            // Adicionar 3 colunas para segregação da Receita Bruta Não Cumulativa
            transferir_valores(1, "RBNC_Tributada"),
            transferir_valores(2, "RBNC_NTributada"),
            transferir_valores(3, "RBNC_Exportação"),
        ])
        // Remover colunas temporárias
        .drop_columns(&["Código do Tipo de Crédito"])?
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            col("Tipo de Operação"),
            col("Tipo de Crédito"),
            col("Código de Situação Tributária (CST)"),
            col("Registro"),
            col("Código Fiscal de Operações e Prestações (CFOP)"),
            col("Código NCM"),
            col("Alíquota de PIS/PASEP (em percentual)"),
            col("Alíquota de COFINS (em percentual)"),
            analisar_natureza_da_bc()?,
        ])
        .agg([
            col(valor_bc).sum(),
            col(valor_item).sum(),
            // Adicionar 6 colunas de Receita segregadas por CST e CFOP.
            col(valor_item)
                .filter(condition_a.and(condition_d.clone()))
                .sum()
                .alias("RBNC_Tributada"),
            col(valor_item)
                .filter(condition_b.and(condition_d.clone()))
                .sum()
                .alias("RBNC_NTributada"),
            col(valor_item)
                .filter(condition_c.and(condition_d.clone()))
                .sum()
                .alias("RBNC_Exportação"),
            col(valor_item)
                .filter(condition_d)
                .sum()
                .alias("RecBrutaNCumulativa"),
            col(valor_item)
                .filter(condition_e)
                .sum()
                .alias("RecBrutaCumulativa"),
            col(valor_item)
                .filter(condition_f)
                .sum()
                .alias("ReceitaBrutaTotal"),
        ])
        .with_columns([when(operacoes_de_ajustes_ou_descontos()?)
            .then(
                (
                    lit(10) * col(top) + // 30 ou 40: Ajustes, 50 ou 60: Descontos
                    when(registros_selecionados)
                    .then(lit(1))      // 1: PIS/PASEP
                    .otherwise(lit(5))
                    // 5: COFINS
                )
                .alias("Natureza da Base de Cálculo dos Créditos"),
            )
            .otherwise(col("Natureza da Base de Cálculo dos Créditos"))])
        .with_columns([when(operacoes_de_ajustes_ou_descontos()?)
            .then(col(valor_item).alias(valor_bc))
            .otherwise(col(valor_bc))])
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_groupby)
}

/// Replicar a segregacao da Receita para CST entre 50 e 66.
fn replicar_linha_de_soma_da_receita(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    // https://pola-rs.github.io/polars-book/user-guide/expressions/window/
    // https://stackoverflow.com/questions/74049748/how-to-get-an-item-in-a-polars-dataframe-column-and-put-it-back-into-the-same-co
    let discrimination_window = [
        "CNPJ Base",
        "Ano do Período de Apuração",
        "Trimestre do Período de Apuração",
        "Mês do Período de Apuração",
    ];

    let selected_columns: [&str; 6] = [
        "RBNC_Tributada",
        "RBNC_NTributada",
        "RBNC_Exportação",
        "RecBrutaNCumulativa",
        "RecBrutaCumulativa",
        "ReceitaBrutaTotal",
    ];

    let lazyframe: LazyFrame = lazyframe
        .with_columns([when(cst_50_a_66()?)
            .then(
                cols(selected_columns)
                    .as_expr()
                    .filter(cst_de_receita_bruta()?)
                    .sum() // soma de valores para cst entre 01 a 09
                    .over(discrimination_window)?,
            )
            .otherwise(
                cols(selected_columns)
                    .as_expr()
                    .over(discrimination_window)?,
            )])
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazyframe)
}

/// Aplica as expressões de rateio proporcional de forma totalmente Lazy sobre as colunas.
fn ratear_bc_dos_creditos_conforme_receita_segregada(
    lazyframe: LazyFrame,
) -> JoinResult<LazyFrame> {
    let rateador = RateioDosCreditos::new();
    // Aplica o lote unificado de expressões gerado pela struct
    let lazyframe: LazyFrame = lazyframe
        .with_columns(rateador.gerar_colunas_rateio()?)
        // Etapa 3 do rateio: nas linhas de crédito, a base líquida (parcela não
        // cumulativa) passa a ser o Valor da Base de Cálculo; a base declarada
        // permanece em ReceitaBrutaTotal.
        .with_column(base_liquida_das_linhas_de_credito()?)
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy();
    Ok(lazyframe)
}

/// Etapa 3: ```Valor da Base de Cálculo``` das linhas de crédito rateadas (CST 50 a 66
/// com receita não nula) recebe a parcela não cumulativa. Sem receita, o rateio não
/// se aplica e o valor declarado é preservado.
fn base_liquida_das_linhas_de_credito() -> JoinResult<Expr> {
    let [valor_bc, ..] = COLUNAS_DE_VALOR;
    Ok(when(cst_50_a_66()?.and(receita_nao_nula()))
        .then(base_liquida_do_credito())
        .otherwise(col(valor_bc))
        .alias(valor_bc))
}

/// Representa a relação percentual entre o valor de uma coluna e o total do período.
fn percentual(valor: &str, total: &str) -> Expr {
    (lit(100) * col(valor) / col(total)).alias(valor)
}

/// Adicionar linha com valores da Receita Bruta para rateio
///
/// Adicionar linha com porcentagens do rateio
///
/// Adicionar linhas de débitos omitidos se auditar == true
fn analisar_operacoes_de_saida(
    lazyframe: LazyFrame,
    auditar: bool,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let receita_bruta_valores: LazyFrame = lazyframe
        .clone()
        .filter(operacoes_de_saida()?)
        .filter(receita_nao_nula())
        .group_by([
            // --- These columns are kept as they are ---
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            col("Tipo de Operação"),
            col("Tipo de Crédito"),
            // This is the most efficient and idiomatic way to create a new
            // column filled with nulls of a specific type.
            // `lit(NULL)` creates a null literal.
            // `.cast(...)` sets the correct data type.
            // Polars will automatically broadcast this literal to match the
            // height of the DataFrame.
            lit(NULL)
                .cast(DataType::Int64)
                .alias("Código de Situação Tributária (CST)"),
            lit(NULL).cast(DataType::String).alias("Registro"),
            lit(NULL)
                .cast(DataType::Int64)
                .alias("Código Fiscal de Operações e Prestações (CFOP)"),
            lit(NULL).cast(DataType::String).alias("Código NCM"),
            lit(NULL)
                .cast(DataType::Float64)
                .alias("Alíquota de PIS/PASEP (em percentual)"),
            lit(NULL)
                .cast(DataType::Float64)
                .alias("Alíquota de COFINS (em percentual)"),
            lit(80i64).alias("Natureza da Base de Cálculo dos Créditos"),
        ])
        .agg([
            col("Valor da Base de Cálculo das Contribuições").sum(),
            col("Valor Total do Item").sum(),
            col("RBNC_Tributada").sum(),
            col("RBNC_NTributada").sum(),
            col("RBNC_Exportação").sum(),
            col("RecBrutaNCumulativa").sum(),
            col("RecBrutaCumulativa").sum(),
            col("ReceitaBrutaTotal").sum(),
        ])
        .with_column(
            lit(NULL)
                .cast(DataType::Float64)
                .alias("Valor da Base de Cálculo das Contribuições"),
        );

    let receita_bruta_percentuais = receita_bruta_valores
        .clone()
        .with_columns([
            // Denominador: "ReceitaBrutaTotal" em todas as colunas
            percentual("RBNC_Tributada", "ReceitaBrutaTotal"),
            percentual("RBNC_NTributada", "ReceitaBrutaTotal"),
            percentual("RBNC_Exportação", "ReceitaBrutaTotal"),
            percentual("RecBrutaNCumulativa", "ReceitaBrutaTotal"),
            percentual("RecBrutaCumulativa", "ReceitaBrutaTotal"),
            percentual("ReceitaBrutaTotal", "ReceitaBrutaTotal"),
        ])
        .with_column(
            lit(81)
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        );

    let lazy_restante: LazyFrame = lazyframe.clone().filter(operacoes_de_saida()?.not());

    // Reunir as partes anteriormente divididas.

    let mut partes = vec![
        receita_bruta_valores,
        receita_bruta_percentuais,
        //debitos_omitidos_ncm_2309,
        lazy_restante,
    ];

    if auditar {
        let debitos_omitidos_ncm_2309 = analisar_debitos_omitidos(lazyframe)?;
        partes.push(debitos_omitidos_ncm_2309);
    }

    // https://docs.rs/polars/latest/polars/prelude/fn.concat.html
    let lazy_total: LazyFrame = concat(partes, union_args)?
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_total)
}

/// Analisar débitos omitidos em Operações de Saída
fn analisar_debitos_omitidos(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let ncm: &str = coluna(Left, "ncm");

    // NCM 2309.90.xx ou 230990xx
    let pattern: Expr = lit(r"^\D*2309\.?90"); // regex
    let ncm_2309: Expr = col(ncm).str().contains(pattern, false);

    // Instrução Normativa RFB nº 2121/2022 (atualmente em vigor), em seu artigo 569:
    // II - preparações classificadas no código 2309.90 da Tipi
    // É vedada a suspensão quando a aquisição for destinada à revenda.
    // Estas operações devem ser tributadas: revenda de mercadorias de NCM 2309.90

    let debitos_omitidos_ncm_2309: LazyFrame = lazyframe
        .filter(operacoes_de_saida()?)
        .filter(csts_nao_tributados()?)
        .filter(cfop_de_exportacao_restritivo()?.not()) // excluir operações de exportação
        .filter(ncm_2309)
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            col("Tipo de Operação"),
            lit(0).alias("Tipo de Crédito"), // TipoCredito::DebitoOmitido = 0,
            col("Código de Situação Tributária (CST)"),
            lit(NULL).cast(DataType::String).alias("Registro"),
            lit(NULL)
                .cast(DataType::Int64)
                .alias("Código Fiscal de Operações e Prestações (CFOP)"),
            lit(NULL).cast(DataType::String).alias("Código NCM"),
            // Alíquotas Básicas
            lit(1.65f64).alias("Alíquota de PIS/PASEP (em percentual)"),
            lit(7.60f64).alias("Alíquota de COFINS (em percentual)"),
            lit(90i64).alias("Natureza da Base de Cálculo dos Créditos"),
        ])
        .agg([
            // Após soma, negativar valores
            col("Valor da Base de Cálculo das Contribuições")
                .sum()
                .neg(),
            col("Valor Total do Item").sum().neg(),
            col("RBNC_Tributada").sum().neg(),
            col("RBNC_NTributada").sum().neg(),
            col("RBNC_Exportação").sum().neg(),
            col("RecBrutaNCumulativa").sum().neg(),
            col("RecBrutaCumulativa").sum().neg(),
            col("ReceitaBrutaTotal").sum().neg(),
        ])
        .with_column(
            // sobrescrever valor
            col("Valor Total do Item").alias("Valor da Base de Cálculo das Contribuições"),
        )
        .with_column(
            // concentar valores dos Débitos na coluna: RBNC_Tributada.
            col("Valor Total do Item").alias("RBNC_Tributada"),
        )
        .with_columns([
            // For the "RBNC_NTributada" column, we create a literal null expression,
            // cast it to the correct type (f64), and alias it with the original column name
            // to ensure it replaces the existing column.
            lit(NULL).cast(DataType::Float64).alias("RBNC_NTributada"),
            // We do the exact same thing for the "RBNC_Exportação" column.
            lit(NULL).cast(DataType::Float64).alias("RBNC_Exportação"),
        ])
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(debitos_omitidos_ncm_2309)
}

/// Agregar colunas para em seguida remover colunas temporárias
fn remover_colunas_temporarias(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    // Collect all temporary column names for later removal
    let colunas_temporarias: Vec<&str> = vec![
        // Remover colunas temporárias
        "Registro",
        "Código Fiscal de Operações e Prestações (CFOP)",
        "Código NCM",
        "Valor Total do Item",
        //"ReceitaBrutaTotal",
    ];

    let lazy: LazyFrame = lazyframe
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            col("Tipo de Operação"),
            col("Tipo de Crédito"),
            col("Código de Situação Tributária (CST)"),
            lit(NULL).cast(DataType::String).alias("Registro"),
            lit(NULL)
                .cast(DataType::Int64)
                .alias("Código Fiscal de Operações e Prestações (CFOP)"),
            lit(NULL).cast(DataType::String).alias("Código NCM"),
            col("Alíquota de PIS/PASEP (em percentual)"),
            col("Alíquota de COFINS (em percentual)"),
            col("Natureza da Base de Cálculo dos Créditos"),
        ])
        .agg([
            col("Valor da Base de Cálculo das Contribuições").sum(),
            col("Valor Total do Item").sum(),
            col("RBNC_Tributada").sum(),
            col("RBNC_NTributada").sum(),
            col("RBNC_Exportação").sum(),
            col("RecBrutaNCumulativa").sum(),
            col("RecBrutaCumulativa").sum(),
            col("ReceitaBrutaTotal").sum(),
        ])
        .drop_columns(&colunas_temporarias)?
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy)
}

fn adicionar_valores_trimestrais(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let lazyframe_trimestral: LazyFrame = lazyframe
        .clone()
        .filter(col("Tipo de Crédito").is_not_null())
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            // Mês NULL para fins de acumulação de valores trimestrais.
            // A ordenação de Null será descendente, ou seja, por último.
            lit(NULL)
                .cast(DataType::Int64)
                .alias("Mês do Período de Apuração"),
            col("Tipo de Operação"),
            col("Tipo de Crédito"),
            col("Código de Situação Tributária (CST)"),
            col("Alíquota de PIS/PASEP (em percentual)"),
            col("Alíquota de COFINS (em percentual)"),
            col("Natureza da Base de Cálculo dos Créditos"),
        ])
        .agg(somar_valores());

    // https://docs.rs/polars/latest/polars/prelude/fn.concat.html
    let lazy_total: LazyFrame = concat(&[lazyframe, lazyframe_trimestral], union_args)?
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_total)
}

/// Base de Cálculo dos Créditos líquida da parcela vinculada à receita cumulativa.
///
/// Custos, despesas e encargos vinculados à receita sujeita ao regime cumulativo não geram crédito:
/// o crédito é apurado somente sobre os vinculados à receita não cumulativa (art. 3º, §§ 7º e 8º, das
/// Leis nº 10.637/2002 e nº 10.833/2003). Nas linhas de crédito e de soma, ```Valor da Base de Cálculo```
/// é, portanto, a ```Receita Bruta Não Cumulativa``` (Tributada + Não Tributada + Exportação); a parcela
/// excluída fica em ```Receita Bruta Cumulativa``` e a base declarada em ```Receita Bruta Total```
/// (Total = líquida + excluída). Os itens da aba de Docs Fiscais mantêm o valor declarado na EFD.
fn base_liquida_do_credito() -> Expr {
    let [valor_bc, _, _, _, nao_cumulativa, ..] = COLUNAS_DE_VALOR;
    col(nao_cumulativa).alias(valor_bc)
}

fn adicionar_linhas_de_soma_da_bc_dos_creditos(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let linha_de_soma_da_bc_dos_creditos: LazyFrame = lazyframe
        .clone()
        .filter(cst_50_a_66()?)
        .with_column(
            (lit(100) + col("Tipo de Crédito"))
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        )
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            col("Tipo de Operação"),
            col("Tipo de Crédito"),
            lit(200i64).alias("Código de Situação Tributária (CST)"),
            col("Alíquota de PIS/PASEP (em percentual)"),
            col("Alíquota de COFINS (em percentual)"),
            col("Natureza da Base de Cálculo dos Créditos"),
        ])
        .agg(somar_valores())
        .with_columns([base_liquida_do_credito()]);

    // https://docs.rs/polars/latest/polars/prelude/fn.concat.html
    let lazy_total: LazyFrame = concat(&[lazyframe, linha_de_soma_da_bc_dos_creditos], union_args)?
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_total)
}

/// Colunas de valores (Base de Cálculo e Receitas) agregadas e apuradas em conjunto.
const COLUNAS_DE_VALOR: [&str; 7] = [
    "Valor da Base de Cálculo das Contribuições",
    "RBNC_Tributada",
    "RBNC_NTributada",
    "RBNC_Exportação",
    "RecBrutaNCumulativa",
    "RecBrutaCumulativa",
    "ReceitaBrutaTotal",
];

/// Soma de cada uma das [`COLUNAS_DE_VALOR`].
fn somar_valores() -> [Expr; 7] {
    COLUNAS_DE_VALOR.map(|nome| col(nome).sum())
}

/// Crédito Apurado no Período (PIS/PASEP ou COFINS) para cada uma das [`COLUNAS_DE_VALOR`].
///
/// As alíquotas têm precisão de 4 casas decimais.
fn apurar_valores(aliquota: &str) -> [Expr; 7] {
    COLUNAS_DE_VALOR.map(|nome| (col(aliquota) * col(nome) / lit(100)).alias(nome))
}

fn adicionar_linhas_de_apuracao_de_pis(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let cst: &str = coluna(Left, "cst");
    let aliq_pis: &str = coluna(Left, "aliq_pis");
    let aliq_cof: &str = coluna(Left, "aliq_cof");

    // Selecionar apenas a linha de "Base de Cálculo dos Créditos:"
    let cst_200: Expr = col(cst).eq(lit(200));

    let lazy_credito_pis: LazyFrame = lazyframe
        .clone()
        .filter(cst_200)
        .with_column(
            // CST 210 temporário para fins de ordenação
            lit(210i64).alias(cst),
        )
        .with_column(lit(NULL).cast(DataType::Float64).alias(aliq_cof))
        .with_columns(apurar_valores(aliq_pis))
        .with_column(
            lit(201)
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        );

    let lazy_debitos_pis: LazyFrame = lazyframe
        .clone()
        .filter(col("Natureza da Base de Cálculo dos Créditos").eq(lit(90)))
        .with_column(lit(NULL).cast(DataType::Float64).alias(aliq_cof))
        .with_columns(apurar_valores(aliq_pis))
        .with_column(
            lit(91)
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        );

    // https://docs.rs/polars/latest/polars/prelude/fn.concat.html
    let lazy_total: LazyFrame =
        concat(&[lazyframe, lazy_credito_pis, lazy_debitos_pis], union_args)?
            .collect()? // Executar procedimento para reduzir tamanho do dataframe
            .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_total)
}

fn adicionar_linhas_de_apuracao_de_cofins(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let cst: &str = coluna(Left, "cst");
    let aliq_pis: &str = coluna(Left, "aliq_pis");
    let aliq_cof: &str = coluna(Left, "aliq_cof");

    // Selecionar apenas a linha de "Base de Cálculo dos Créditos:"
    let cst_200: Expr = col(cst).eq(lit(200));

    let lazy_credito_cofins: LazyFrame = lazyframe
        .clone()
        .filter(cst_200)
        .with_column(
            // CST 250 temporário para fins de ordenação
            lit(250i64).alias(cst),
        )
        .with_column(lit(NULL).cast(DataType::Float64).alias(aliq_pis))
        .with_columns(apurar_valores(aliq_cof))
        .with_column(
            lit(205)
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        );

    let lazy_debitos_cofins: LazyFrame = lazyframe
        .clone()
        .filter(col("Natureza da Base de Cálculo dos Créditos").eq(lit(90)))
        .with_column(lit(NULL).cast(DataType::Float64).alias(aliq_pis))
        .with_columns(apurar_valores(aliq_cof))
        .with_column(
            lit(95)
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        );

    // https://docs.rs/polars/latest/polars/prelude/fn.concat.html
    let lazy_total: LazyFrame = concat(
        &[lazyframe, lazy_credito_cofins, lazy_debitos_cofins],
        union_args,
    )?
    .collect()? // Executar procedimento para reduzir tamanho do dataframe
    .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_total)
}

fn adicionar_bc_dos_creditos_valor_total(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    // Selecionar apenas a linha de "Base de Cálculo dos Créditos:"
    let cst_200: Expr = col("Código de Situação Tributária (CST)").eq(lit(200));
    let aliq_pis: &str = coluna(Left, "aliq_pis");
    let aliq_cof: &str = coluna(Left, "aliq_cof");

    let bc_dos_creditos_valor_total: LazyFrame = lazyframe
        .clone()
        .filter(cst_200)
        .with_column(
            lit(300)
                .alias("Natureza da Base de Cálculo dos Créditos")
                .cast(DataType::Int64),
        )
        // Soma Mensal
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            lit(1i64).cast(DataType::Int64).alias("Tipo de Operação"),
            // Tipo de Crédito como NULL para representar o valor total.
            // A ordenação de Null será descendente, ou seja, por último.
            lit(NULL).cast(DataType::Int64).alias("Tipo de Crédito"),
            lit(400i64).alias("Código de Situação Tributária (CST)"),
            lit(NULL).cast(DataType::Float64).alias(aliq_pis),
            lit(NULL).cast(DataType::Float64).alias(aliq_cof),
            col("Natureza da Base de Cálculo dos Créditos"),
        ])
        .agg(somar_valores());

    // https://docs.rs/polars/latest/polars/prelude/fn.concat.html
    let lazy_total: LazyFrame = concat(&[lazyframe, bc_dos_creditos_valor_total], union_args)?
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(lazy_total)
}

fn adicionar_linhas_credito_apos_descontos(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let aliq_pis: &str = coluna(Left, "aliq_pis");
    let aliq_cof: &str = coluna(Left, "aliq_cof");
    let natureza: &str = coluna(Left, "natureza");

    // Filtros para agrupar o que compõe o "Disponível"
    // PIS: Apurado (201) + Ajustes/Descontos (31, 41, 51, 61)
    let nat_pis = [31, 41, 51, 61, 91, 201, 211];
    let series_pis = Series::new(natureza.into(), nat_pis);
    let literal_series_pis: Expr = series_pis.to_list_expr()?;
    let filter_pis: Expr = col(natureza).is_in(literal_series_pis, true);

    // COFINS: Apurado (205) + Ajustes/Descontos (35, 45, 55, 65)
    let nat_cofins = [35, 45, 55, 65, 95, 205, 215];
    let series_cofins = Series::new(natureza.into(), nat_cofins);
    let literal_series_cofins: Expr = series_cofins.to_list_expr()?;
    let filter_cofins: Expr = col(natureza).is_in(literal_series_cofins, true);

    let criar_linha_disponivel = |filtro: Expr, novo_id: i64| {
        lazyframe
            .clone()
            .filter(filtro)
            .group_by([
                col("CNPJ Base"),
                col("Ano do Período de Apuração"),
                col("Trimestre do Período de Apuração"),
                col("Mês do Período de Apuração"),
                lit(6i64).cast(DataType::Int64).alias("Tipo de Operação"),
                col("Tipo de Crédito"),
                lit(405i64).alias("Código de Situação Tributária (CST)"), // ID temporário para ordenação
                lit(NULL).cast(DataType::Float64).alias(aliq_pis),
                lit(NULL).cast(DataType::Float64).alias(aliq_cof),
                lit(novo_id).alias(natureza).cast(DataType::Int64),
            ])
            .agg(somar_valores())
    };

    let disponivel_pis = criar_linha_disponivel(filter_pis, 221); // 221: Disponível PIS
    let disponivel_cofins = criar_linha_disponivel(filter_cofins, 225); // 225: Disponível COFINS

    let total = concat(&[lazyframe, disponivel_pis, disponivel_cofins], union_args)?
        .collect()? // Executar procedimento para reduzir tamanho do dataframe
        .lazy(); // Lazy operations don’t execute until we call collect.

    Ok(total)
}

/// Natureza da linha de saldo (PIS/PASEP: 301 a 304; COFINS: 305 a 308), conforme as colunas de rateio do crédito.
///
/// Análise conjunta do saldo líquido (soma algébrica da parcela não cumulativa) e das colunas
/// `Tributada`, `Não Tributada` e `de Exportação`, vinculadas à receita bruta não cumulativa:
///
/// * saldo negativo: débito, ou seja, contribuição a recolher (+1);
/// * saldo positivo com crédito vinculado à receita Tributada e à Não Tributada ou de Exportação:
///   passível de desconto ou ressarcimento (+3);
/// * saldo positivo somente com crédito vinculado à receita Não Tributada ou de Exportação:
///   passível de ressarcimento (+2), no limite dessas parcelas (art. 49 da IN RFB nº 2.055/2021);
/// * demais casos (crédito vinculado somente à receita Tributada, ou saldo nulo): passível de desconto.
fn classificar_saldo(
    nat_col: &str,
    trib: &str,
    ntrib: &str,
    export: &str,
    nao_cumulativa: &str,
) -> Expr {
    // Saldo líquido (soma algébrica) da parcela não cumulativa e suas parcelas vinculadas à receita
    // Tributada (só desconto) e Não Tributada ou de Exportação (admitem ressarcimento).
    let saldo: Expr = col(nao_cumulativa);
    let tributada: Expr = col(trib).fill_null(lit(0.0));
    let elegivel: Expr = col(ntrib).fill_null(lit(0.0)) + col(export).fill_null(lit(0.0));

    let positivo: Expr = saldo.clone().gt(lit(SMALL_VALUE));
    let com_tributada: Expr = tributada.gt(lit(SMALL_VALUE));
    let com_nao_tributada_ou_exportacao: Expr = elegivel.gt(lit(SMALL_VALUE));

    when(saldo.lt(lit(-SMALL_VALUE)))
        .then(col(nat_col) + lit(1)) // 301 -> 302 e 305 -> 306: Contribuição a Recolher
        .when(
            positivo
                .clone()
                .and(com_tributada)
                .and(com_nao_tributada_ou_exportacao.clone()),
        )
        .then(col(nat_col) + lit(3)) // 301 -> 304 e 305 -> 308: Passível de Desconto ou Ressarcimento
        .when(positivo.and(com_nao_tributada_ou_exportacao))
        .then(col(nat_col) + lit(2)) // 301 -> 303 e 305 -> 307: Passível de Ressarcimento
        .otherwise(col(nat_col)) // 301 e 305: Passível de Desconto (somente Tributada) ou saldo nulo
        .cast(DataType::Int64)
        .alias(nat_col)
}

fn adicionar_saldo_passivel_de_ressarcimento(
    lazyframe: LazyFrame,
    union_args: UnionArgs,
) -> JoinResult<LazyFrame> {
    let nat_col: &str = coluna(Left, "natureza");
    let cst_col: &str = coluna(Left, "cst");
    let aliq_pis: &str = coluna(Left, "aliq_pis");
    let aliq_cof: &str = coluna(Left, "aliq_cof");
    let [_, trib, ntrib, export, nao_cumulativa, ..] = COLUNAS_DE_VALOR;

    let series = Series::new(nat_col.into(), &[221, 225]);
    let literal_series: Expr = series.to_list_expr()?;

    // Filtramos as naturezas de "Crédito Disponível" (PIS: 221 e COFINS: 225)
    // e mapeamos para as naturezas de "Saldo Passível de Ressarcimento" (301 e 305)
    let saldos: LazyFrame = lazyframe
        .clone()
        .filter(cst_50_a_66()?.not())
        .filter(col(nat_col).is_in(literal_series, true))
        .with_columns([
            // Mapeamento dinâmico da Natureza de destino
            when(col(nat_col).eq(lit(221)))
                .then(lit(301)) // PIS
                .otherwise(lit(305)) // COFINS
                .alias(nat_col)
                .cast(DataType::Int64),
            // Mapeamento dinâmico do CST para ordenação
            when(col(nat_col).eq(lit(221)))
                .then(lit(410)) // PIS
                .otherwise(lit(450)) // COFINS
                .alias(cst_col)
                .cast(DataType::Int64),
        ])
        .group_by([
            col("CNPJ Base"),
            col("Ano do Período de Apuração"),
            col("Trimestre do Período de Apuração"),
            col("Mês do Período de Apuração"),
            lit(1i64).cast(DataType::Int64).alias("Tipo de Operação"),
            // Tipo de Crédito como NULL para representar o valor total.
            // A ordenação de Null será descendente, ou seja, por último.
            lit(NULL).cast(DataType::Int64).alias("Tipo de Crédito"),
            col(cst_col),
            lit(NULL).cast(DataType::Float64).alias(aliq_pis),
            lit(NULL).cast(DataType::Float64).alias(aliq_cof),
            col(nat_col),
        ])
        .agg(somar_valores())
        .with_columns([classificar_saldo(
            nat_col,
            trib,
            ntrib,
            export,
            nao_cumulativa,
        )]);

    // Concatena o dataframe original com as novas linhas de saldo calculadas
    Ok(concat(&[lazyframe, saldos], union_args)?.collect()?.lazy())
}

/// Formata os valores das colunas aplicando arredondamento e filtrando dados insignificantes.
///
/// Esta função executa duas transformações principais sobre as colunas selecionadas:
/// 1. Arredonda cada coluna alvo para 4 casas decimais.
/// 2. Substitui valores absolutos abaixo do limite [`SMALL_VALUE`] por `NULL`.
///
/// Como as transformações em planos lógicos do Polars são infalíveis durante a sua
/// construção, esta função retorna diretamente um [`LazyFrame`], simplificando o
/// encadeamento de métodos e evitando o envolvimento desnecessário em um tipo `Result`.
///
/// # Parâmetros
///
/// * `lazyframe` - O [`LazyFrame`] de entrada contendo as colunas a serem formatadas.
fn formatar_valores(lazyframe: LazyFrame) -> LazyFrame {
    let aliq_pis = coluna(Left, "aliq_pis"); // "Alíquota de PIS/PASEP (em percentual)"
    let aliq_cof = coluna(Left, "aliq_cof"); // "Alíquota de COFINS (em percentual)"
    let valor_bc = coluna(Left, "valor_bc"); // "Valor da Base de Cálculo das Contribuições"

    let aliquotas_e_valores = [
        aliq_pis,
        aliq_cof,
        valor_bc,
        "RBNC_Tributada",
        "RBNC_NTributada",
        "RBNC_Exportação",
        "RecBrutaNCumulativa",
        "RecBrutaCumulativa",
        "ReceitaBrutaTotal",
    ];

    // Define a expressão de arredondamento multi-coluna.
    let valor_arredondado: Expr = cols(aliquotas_e_valores).as_expr().round_expr(4);

    // Clonamos a expressão de referência para evitar reconstruir a AST do zero.
    // O otimizador CSE do Polars garante que o arredondamento seja processado apenas uma vez.
    let condicao: Expr = valor_arredondado.clone().abs().gt_eq(lit(SMALL_VALUE));

    // Retorna o plano lógico modificado diretamente.
    lazyframe.with_columns([when(condicao).then(valor_arredondado).otherwise(lit(NULL))])
}

/// Ordenar linhas da coluna Natureza da Base de Cálculo
fn ordenar_linhas(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let cst: &str = coluna(Left, "cst");
    let tipo_operacao: &str = coluna(Left, "tipo_operacao");
    let tipo_cred: &str = coluna(Left, "tipo_cred");

    // 1. Criamos uma lógica de "ranking" apenas para a ordenação
    let ordem_tipo_de_credito = when(col(tipo_operacao).eq(lit(2)).and(col(tipo_cred).is_null())) // Se for Saída (2)
        .then(lit(0.0)) // Atribua 0 (menor valor)
        .when(col(tipo_cred).eq(lit(0))) // TipoCredito::DebitoOmitido = 0
        .then(lit(0.1))
        .otherwise(col(tipo_cred)); // Senão, mantenha o original (1, 2, 3 ...)

    let lazy_sorted: LazyFrame = lazyframe
        .sort_by_exprs(
            vec![
                col("CNPJ Base"),
                col("Ano do Período de Apuração"),
                col("Trimestre do Período de Apuração"),
                col("Mês do Período de Apuração"), // Jan..Dez -> null (Trimestral)
                ordem_tipo_de_credito,             // 1..99 -> null (Total)
                col("Tipo de Operação"), // 1: Entrada, 3/4: Ajustes, 5: Desc. Próprio, 6: Desc. Posterior
                col(cst).fill_null(lit(0)), // <--- CST nulo (0) fica antes do Disponível (405)
                col("Natureza da Base de Cálculo dos Créditos"), // Desempata PIS (...1) antes de COFINS (...5)
                col("Alíquota de COFINS (em percentual)"),
                col("Alíquota de PIS/PASEP (em percentual)"),
                col("Valor da Base de Cálculo das Contribuições"),
            ],
            // https://github.com/pola-rs/polars/pull/15590
            SortMultipleOptions::default()
                .with_maintain_order(true)
                .with_multithreaded(true)
                .with_order_descending(false)
                .with_nulls_last(true), // <--- Garante que a soma (null) fique abaixo dos meses 1-12
        )
        .with_column(
            when(col(cst).gt(lit(100)))
                .then(lit(NULL)) // replace by null
                .otherwise(col(cst)) // keep original value
                .alias(cst),
        );

    Ok(lazy_sorted.collect()?.lazy())
}

fn rename_columns(lazyframe: LazyFrame) -> JoinResult<LazyFrame> {
    let de = [
        "RBNC_Tributada",
        "RBNC_NTributada",
        "RBNC_Exportação",
        "RecBrutaNCumulativa",
        "RecBrutaCumulativa",
        "ReceitaBrutaTotal",
    ];

    let para = [
        "Crédito vinculado à Receita Bruta Não Cumulativa: Tributada",
        "Crédito vinculado à Receita Bruta Não Cumulativa: Não Tributada",
        "Crédito vinculado à Receita Bruta Não Cumulativa: de Exportação",
        "Crédito vinculado à Receita Bruta Não Cumulativa",
        "Crédito vinculado à Receita Bruta Cumulativa (Valores Excluídos)",
        "Crédito vinculado à Receita Bruta Total",
    ];

    Ok(lazyframe.rename(de, para, true).collect()?.lazy())
}

//----------------------------------------------------------------------------//
//                                   Tests                                    //
//----------------------------------------------------------------------------//

// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

/// Run tests with:
/// cargo test -- --show-output tests_consolidacao
#[cfg(test)]
mod tests_consolidacao {
    use super::*;
    use crate::{EXPLODE_OPTIONS, configure_the_environment, get_output_as_boolean};

    // cargo test -- --help
    // cargo test -- --nocapture
    // cargo test -- --show-output

    #[test]
    /// See polars-0.33.2/tests/it/lazy/explodes.rs
    ///
    /// cargo test -- --show-output test_explode_row_numbers
    fn test_explode_row_numbers() -> PolarsResult<()> {
        configure_the_environment();

        let df_init = df![
            "text" => [
                "one two three four",
                "uno dos tres cuatro",
                "um dois três quatro",
            ]
        ]?;

        println!("df_init: {df_init}\n");

        let df = df_init
            .lazy()
            .select([col("text").str().split(lit(" ")).alias("tokens")])
            .with_row_index("row_nr", None)
            .explode(cols(["tokens"]), EXPLODE_OPTIONS)
            .select([col("row_nr"), col("tokens")])
            .collect()?;

        println!("df: {df}\n");

        assert_eq!(df.shape(), (12, 2));
        Ok(())
    }

    #[test]
    /// See polars-0.33.2/tests/it/lazy/explodes.rs
    ///
    /// cargo test -- --show-output duplicar_linhas_do_dataframe
    fn duplicar_linhas_do_dataframe() -> JoinResult<()> {
        configure_the_environment();

        let dataframe01: DataFrame = df! [
            "Código" => [108, 201, 308, 201, 101],
            "Registro" => ["CTe", "cte", "xx", "NFe", "NotaFiscal"],
            "Descrição CFOP" => ["Anula", "amostra", "brinde", "Anula", "anulação"],
        ]?;

        println!("dataframe01: {dataframe01}\n");

        let filtro_codigo: Expr = col("Código").floor_div(lit(100)).eq(lit(2));

        let lazyframe: LazyFrame = dataframe01
            .lazy()
            .with_column(
                when(filtro_codigo)
                    .then(lit(9))
                    .otherwise(col("Código"))
                    .alias("Código Div"),
            )
            // repeat each row in a polars dataframe a particular number of times?
            .select(&[all().as_expr().repeat_by(lit(2)).explode(EXPLODE_OPTIONS)])
            //.explode([col("contador")]);
            // contador de linhas
            .with_row_index("contador", Some(1u32));

        println!("lazyframe: {}\n", lazyframe.clone().collect()?);

        let lazyframe: LazyFrame = lazyframe.with_columns([
            //when(col("contador") % lit(2) == lit(0))
            when(col("contador").map(
                move |col| {
                    Ok(col
                        .u32()?
                        .iter()
                        .map(|opt_u32: Option<u32>| opt_u32.map(|value| value % 2 == 0))
                        .collect::<BooleanChunked>()
                        .into_column())
                },
                // GetOutput::from_type(DataType::Boolean),
                get_output_as_boolean,
            ))
            .then(lit("nº par").alias("Registro"))
            .otherwise(col("Registro")),
        ]);

        let dataframe02: DataFrame = lazyframe.collect()?;

        println!("dataframe02: {dataframe02}\n");

        // Get columns from dataframe
        let natureza: &Column = dataframe02.column("Registro")?;

        let col: Column = Column::new(
            "Registro".into(),
            &[
                "CTe",
                "nº par",
                "cte",
                "nº par",
                "xx",
                "nº par",
                "NFe",
                "nº par",
                "NotaFiscal",
                "nº par",
            ],
        );

        assert_eq!(natureza, &col);

        Ok(())
    }

    #[test]
    /// Fonte: polars-core-0.30.0/src/frame/mod.rs
    ///
    /// cargo test -- --show-output test_slice_args
    fn test_slice_args() -> PolarsResult<()> {
        configure_the_environment();

        let groups: StringChunked = std::iter::repeat_n("a", 10)
            .chain(std::iter::repeat_n("b", 20))
            .collect();

        let dataframe01: DataFrame = df![
            "groups" => groups.into_series(),
            "vals" => 0i32..30
        ]?;

        println!("dataframe01: {dataframe01}\n");

        let dataframe02: DataFrame = dataframe01
            .lazy()
            .group_by_stable([col("groups")])
            // pub fn slice<E, F>(self, offset: E, length: F) -> Expr
            // a_length = 10 * 0.2 = 2
            // b_length = 20 * 0.2 = 4
            .agg([col("vals").slice(lit(2), (len() * lit(2)) / lit(10))])
            .collect()?;

        println!("dataframe02: {dataframe02}\n");

        let out = dataframe02.column("vals")?.explode(EXPLODE_OPTIONS)?;
        let out = out.i32().unwrap();
        assert_eq!(
            out.into_no_null_iter().collect::<Vec<_>>(),
            &[2, 3, 12, 13, 14, 15]
        );

        Ok(())
    }

    #[test]
    /// See polars-lazy-version/src/tests/streaming.rs
    ///
    /// See polars-lazy-version/src/tests/queries.rs
    ///
    /// cargo test -- --show-output test_sort_by
    fn test_sort_by() -> PolarsResult<()> {
        let df: DataFrame = df![
            "a" => [1, 2, 3, 4, 5],
            "b" => [1, 1, 1, 2, 2],
            "c" => [2, 3, 1, 2, 1],
        ]?;

        println!("dataframe01: {df}\n");

        // evaluate
        let out: DataFrame = df
            .lazy()
            .sort_by_exprs(
                vec![
                    col("b"),
                    col("c"),
                    // col("a"), // "b" e "c" determina a ordem de "a".
                ],
                SortMultipleOptions::default()
                    .with_maintain_order(true)
                    .with_multithreaded(true)
                    .with_order_descending(false)
                    .with_nulls_last(false),
            )
            .collect()?;

        println!("dataframe02: {out}\n");

        assert_eq!(
            out,
            df!(
                "a" => [3, 1, 2, 5, 4],
                "b" => [1, 1, 1, 2, 2],
                "c" => [1, 2, 3, 1, 2],
            )?
        );

        Ok(())
    }

    #[test]
    /// operators: neq, eq, gt, gteq, lt, lteq
    ///
    /// cargo test -- --show-output null_in_conditional
    fn null_in_conditional() -> PolarsResult<()> {
        let df01: DataFrame = df![
            "Category" => ["Food", "Clothes", "Unknown", "Gender", "Unknown", "Gender"],
            "Code"     => [10, 20, 30, 25, 3, 75],
            "Anular"   => [15, 25, 35, 23, 7, 77],
        ]?;

        println!("dataframe01: {df01}\n");

        /*
        dataframe01: shape: (6, 3)
        ┌──────────┬──────┬────────┐
        │ Category ┆ Code ┆ Anular │
        │ ---      ┆ ---  ┆ ---    │
        │ str      ┆ i32  ┆ i32    │
        ╞══════════╪══════╪════════╡
        │ Food     ┆ 10   ┆ 15     │
        │ Clothes  ┆ 20   ┆ 25     │
        │ Unknown  ┆ 30   ┆ 35     │
        │ Gender   ┆ 25   ┆ 23     │
        │ Unknown  ┆ 3    ┆ 7      │
        │ Gender   ┆ 75   ┆ 77     │
        └──────────┴──────┴────────┘
        */

        let condition: Expr = col("Category").eq(lit("Unknown"));

        // if the condition is satisfied, null all values ​​in the row
        let df02: DataFrame = df01
            .lazy()
            .with_columns([
                when(condition)
                    .then(lit(NULL))
                    .otherwise(all())
                    .name()
                    .keep(), // .keep_name()
            ])
            .collect()?;

        println!("dataframe02: {df02}\n");

        /*
        dataframe02: shape: (6, 3)
        ┌──────────┬──────┬────────┐
        │ Category ┆ Code ┆ Anular │
        │ ---      ┆ ---  ┆ ---    │
        │ str      ┆ i32  ┆ i32    │
        ╞══════════╪══════╪════════╡
        │ Food     ┆ 10   ┆ 15     │
        │ Clothes  ┆ 20   ┆ 25     │
        │ null     ┆ null ┆ null   │
        │ Gender   ┆ 25   ┆ 23     │
        │ null     ┆ null ┆ null   │
        │ Gender   ┆ 75   ┆ 77     │
        └──────────┴──────┴────────┘
        */

        let df03: DataFrame = df02
            .clone()
            .lazy()
            .group_by([col("Category")])
            .agg([col("Code").sum(), col("Anular").sum()])
            .collect()?;

        println!("dataframe03: {df03}\n");

        /*
        dataframe03: shape: (4, 3)
        ┌──────────┬──────┬────────┐
        │ Category ┆ Code ┆ Anular │
        │ ---      ┆ ---  ┆ ---    │
        │ str      ┆ i32  ┆ i32    │
        ╞══════════╪══════╪════════╡
        │ Clothes  ┆ 20   ┆ 25     │
        │ Gender   ┆ 100  ┆ 100    │
        │ null     ┆ 0    ┆ 0      │
        │ Food     ┆ 10   ┆ 15     │
        └──────────┴──────┴────────┘
        */

        let df04: DataFrame = df03
            .clone()
            .lazy()
            .filter(col("Category").is_not_null())
            .sort(["Anular"], Default::default())
            .collect()?;

        println!("dataframe04: {df04}\n");

        /*
        dataframe04: shape: (3, 3)
        ┌──────────┬──────┬────────┐
        │ Category ┆ Code ┆ Anular │
        │ ---      ┆ ---  ┆ ---    │
        │ str      ┆ i32  ┆ i32    │
        ╞══════════╪══════╪════════╡
        │ Food     ┆ 10   ┆ 15     │
        │ Clothes  ┆ 20   ┆ 25     │
        │ Gender   ┆ 100  ┆ 100    │
        └──────────┴──────┴────────┘
        */

        // Get columns from dataframe
        let anular: &Column = df04.column("Anular")?;

        let col = Column::new("Anular".into(), [Some(15), Some(25), Some(100)]);

        assert_eq!(anular, &col);

        Ok(())
    }
}

/// Run tests with:
/// cargo test -- --show-output tests_valores_auxiliares
#[cfg(test)]
mod tests_valores_auxiliares {
    use super::*;

    fn df_de_valores() -> PolarsResult<DataFrame> {
        let mut colunas: Vec<Column> = COLUNAS_DE_VALOR
            .iter()
            .map(|nome| Column::new((*nome).into(), [1000.0, 2000.0]))
            .collect();
        colunas.push(Column::new("aliquota".into(), [1.65, 7.6]));

        DataFrame::new(2, colunas)
    }

    #[test]
    fn apurar_valores_aplica_a_aliquota_em_todas_as_colunas() -> PolarsResult<()> {
        let resultado = df_de_valores()?
            .lazy()
            .with_columns(apurar_valores("aliquota"))
            .collect()?;

        for nome in COLUNAS_DE_VALOR {
            let valores: Vec<f64> = resultado.column(nome)?.f64()?.iter().flatten().collect();
            assert_eq!(valores.len(), 2, "{nome}");
            assert!((valores[0] - 16.5).abs() < 1e-9, "{nome}: {valores:?}");
            assert!((valores[1] - 152.0).abs() < 1e-9, "{nome}: {valores:?}");
        }

        Ok(())
    }

    #[test]
    fn somar_valores_soma_todas_as_colunas() -> PolarsResult<()> {
        let resultado = df_de_valores()?.lazy().select(somar_valores()).collect()?;

        assert_eq!(resultado.height(), 1);
        assert_eq!(resultado.width(), COLUNAS_DE_VALOR.len());

        for nome in COLUNAS_DE_VALOR {
            let soma = resultado.column(nome)?.f64()?.get(0);
            assert_eq!(soma, Some(3000.0), "{nome}");
        }

        Ok(())
    }
}

/// Run tests with:
/// cargo test -- --show-output tests_classificar_saldo
#[cfg(test)]
mod tests_classificar_saldo {
    use super::*;

    /// Base de CNPJ fictícia.
    const CNPJ_FICTICIO: &str = "29.456.789";
    const MES: &str = "Mês do Período de Apuração";

    /// Naturezas das linhas de saldo dos meses 1, 2 e 3 e do trimestre (nesta ordem).
    ///
    /// * `naturezas`: (Crédito Disponível, Saldo), por exemplo (221, 301);
    /// * `partes`: crédito Tributada, Não Tributada e de Exportação, em cada mês.
    fn naturezas_do_saldo(naturezas: (i64, i64), partes: [[f64; 3]; 3]) -> JoinResult<Vec<i64>> {
        let nat = coluna(Left, "natureza");
        let total: [f64; 3] = std::array::from_fn(|m| partes.iter().map(|p| p[m]).sum());
        let com_trimestre = |meses: [f64; 3]| -> Vec<f64> {
            vec![meses[0], meses[1], meses[2], meses.iter().sum()]
        };

        let mut colunas: Vec<Column> = vec![
            Column::new("CNPJ Base".into(), [CNPJ_FICTICIO; 4]),
            Column::new("Ano do Período de Apuração".into(), [2024i64; 4]),
            Column::new("Trimestre do Período de Apuração".into(), [1i64; 4]),
            Column::new(MES.into(), [Some(1i64), Some(2), Some(3), None]),
            Column::new("Tipo de Operação".into(), [6i64; 4]),
            Column::new("Tipo de Crédito".into(), [None::<i64>; 4]),
            Column::new(coluna(Left, "cst").into(), [405i64; 4]),
            Column::new(coluna(Left, "aliq_pis").into(), [None::<f64>; 4]),
            Column::new(coluna(Left, "aliq_cof").into(), [None::<f64>; 4]),
            Column::new(nat.into(), [naturezas.0; 4]),
        ];
        for (nome, valores) in COLUNAS_DE_VALOR.iter().zip([
            com_trimestre(total),
            com_trimestre(partes[0]),
            com_trimestre(partes[1]),
            com_trimestre(partes[2]),
            com_trimestre(total),
            com_trimestre([0.0; 3]),
            com_trimestre(total),
        ]) {
            colunas.push(Column::new((*nome).into(), valores));
        }

        let entrada = DataFrame::new(4, colunas)?;
        let saida =
            adicionar_saldo_passivel_de_ressarcimento(entrada.lazy(), argumentos_de_uniao())?
                .filter(
                    col(nat)
                        .gt_eq(lit(naturezas.1))
                        .and(col(nat).lt_eq(lit(naturezas.1 + 3))),
                )
                .sort_by_exprs(
                    vec![col(MES)],
                    SortMultipleOptions::default().with_nulls_last(true),
                )
                .collect()?;

        Ok(saida.column(nat)?.i64()?.iter().flatten().collect())
    }

    const ZERO: [f64; 3] = [0.0; 3];

    #[test]
    /// Somente receita Tributada: o crédito só admite desconto (301).
    fn credito_vinculado_somente_a_receita_tributada_e_passivel_de_desconto() -> JoinResult<()> {
        let obtido = naturezas_do_saldo((221, 301), [[100.0, 50.0, 0.0], ZERO, ZERO])?;

        assert_eq!(obtido, vec![301, 301, 301, 301]);

        Ok(())
    }

    #[test]
    /// Somente Não Tributada ou Exportação (sem Tributada): passível de ressarcimento (303); com Tributada também: 304.
    fn saldo_positivo_com_receita_nao_tributada_ou_exportacao_e_passivel_de_ressarcimento()
    -> JoinResult<()> {
        let partes = [[100.0, 0.0, 0.0], [0.0, 50.0, 0.0], [0.0, 0.0, 20.0]];
        let obtido = naturezas_do_saldo((221, 301), partes)?;

        // Mês 1: só Tributada; mês 2: só Não Tributada; mês 3: só Exportação; trimestre: as três.
        assert_eq!(obtido, vec![301, 303, 303, 304]);

        Ok(())
    }

    #[test]
    /// Crédito vinculado à receita Tributada e à Não Tributada: passível de desconto ou ressarcimento (304).
    fn credito_vinculado_a_receita_tributada_e_nao_tributada_e_passivel_de_desconto_ou_ressarcimento()
    -> JoinResult<()> {
        let partes = [[100.0, 0.0, 0.0], [50.0, 0.0, 0.0], ZERO];
        let obtido = naturezas_do_saldo((221, 301), partes)?;

        assert_eq!(obtido, vec![304, 301, 301, 304]);

        Ok(())
    }

    #[test]
    /// Saldo negativo é débito (contribuição a recolher), mesmo com crédito vinculado à receita Não Tributada.
    fn saldo_negativo_e_contribuicao_a_recolher() -> JoinResult<()> {
        let partes = [[-500.0, 300.0, 0.0], [100.0, 0.0, 0.0], ZERO];
        let obtido = naturezas_do_saldo((221, 301), partes)?;

        // Mês 1: -500 + 100 = -400 (débito); mês 2: 300 só da Tributada (desconto); mês 3: nulo;
        // trimestre: -200 + 100 = -100 (débito).
        assert_eq!(obtido, vec![302, 301, 301, 302]);

        Ok(())
    }

    #[test]
    /// COFINS usa as naturezas 305 a 308.
    fn cofins_usa_as_naturezas_305_a_308() -> JoinResult<()> {
        let partes = [[-100.0, 0.0, 0.0], [0.0, 30.0, 0.0], ZERO];
        let obtido = naturezas_do_saldo((225, 305), partes)?;
        let misto = naturezas_do_saldo((225, 305), [[10.0, 0.0, 0.0], [5.0, 0.0, 0.0], ZERO])?;
        assert_eq!(misto, vec![308, 305, 305, 308]);

        assert_eq!(obtido, vec![306, 307, 305, 306]);

        Ok(())
    }
}

/// Run tests with:
/// cargo test -- --show-output tests_base_liquida
#[cfg(test)]
mod tests_base_liquida {
    use super::*;

    #[test]
    /// A linha de soma da base de cálculo dos créditos é líquida da parcela vinculada à receita cumulativa;
    /// as linhas de origem mantêm o valor declarado, e `Total` = `Valor` líquido + parcela cumulativa.
    fn soma_da_base_de_calculo_e_liquida_da_parcela_cumulativa() -> JoinResult<()> {
        let cst = coluna(Left, "cst");
        let nat = coluna(Left, "natureza");
        let [
            valor_bc,
            trib,
            ntrib,
            export,
            nao_cumulativa,
            cumulativa,
            total,
        ] = COLUNAS_DE_VALOR;

        // Base fictícia: CST 53 (rateado: 900 não cumulativa + 100 cumulativa) e CST 50 (apropriação direta).
        let entrada = df![
            "CNPJ Base" => ["29.456.789"; 2],
            "Ano do Período de Apuração" => [2024i64; 2],
            "Trimestre do Período de Apuração" => [1i64; 2],
            "Mês do Período de Apuração" => [1i64; 2],
            "Tipo de Operação" => [1i64; 2],
            "Tipo de Crédito" => [1i64; 2],
            cst => [53i64, 50],
            "Alíquota de PIS/PASEP (em percentual)" => [1.65; 2],
            "Alíquota de COFINS (em percentual)" => [7.6; 2],
            nat => [1i64; 2],
            valor_bc => [1000.0, 500.0],
            trib => [Some(600.0), Some(500.0)],
            ntrib => [Some(300.0), None],
            export => [None::<f64>, None],
            nao_cumulativa => [900.0, 500.0],
            cumulativa => [Some(100.0), None],
            total => [1000.0, 500.0],
        ]?;

        let resultado: DataFrame =
            adicionar_linhas_de_soma_da_bc_dos_creditos(entrada.lazy(), argumentos_de_uniao())?
                .collect()?;

        let soma = resultado
            .clone()
            .lazy()
            .filter(col(cst).eq(lit(200i64)))
            .collect()?;
        assert_eq!(soma.height(), 1);

        let obtido = |df: &DataFrame, nome: &str| -> PolarsResult<Option<f64>> {
            Ok(df.column(nome)?.f64()?.get(0))
        };
        assert_eq!(obtido(&soma, valor_bc)?, Some(1400.0)); // líquida: 900 + 500
        assert_eq!(obtido(&soma, nao_cumulativa)?, Some(1400.0));
        assert_eq!(obtido(&soma, cumulativa)?, Some(100.0)); // valores excluídos
        assert_eq!(obtido(&soma, total)?, Some(1500.0)); // base declarada: 1.400 + 100

        let origem = resultado.lazy().filter(col(cst).eq(lit(53i64))).collect()?;
        assert_eq!(obtido(&origem, valor_bc)?, Some(1000.0)); // linha de origem: valor declarado

        Ok(())
    }
}
/// Run tests with:
/// cargo test -- --show-output tests_formatar_valores
#[cfg(test)]
mod tests_formatar_valores {
    use super::*;
    use crate::configure_the_environment;

    #[test]
    /// Tests the formatting, rounding, and negligible value filtering of `formatar_valores`.
    fn test_formatar_valores_comportamento() -> JoinResult<()> {
        // Configure standard terminal output for debug printing if tests fail
        configure_the_environment();

        let aliq_pis = coluna(Left, "aliq_pis");
        let aliq_cof = coluna(Left, "aliq_cof");
        let valor_bc = coluna(Left, "valor_bc");

        // Construct a mock DataFrame containing all required columns.
        // We include positive, negative, null, exactly on-threshold, and below-threshold values.
        let df_input = df![
            aliq_pis => [
                Some(1.65348), // Should round to 1.6535 (kept)
                Some(0.0001),  // Exactly on threshold (kept)
                Some(0.00003), // Rounds to 0.0000 (should become NULL)
                None,          // Existing NULL (should remain NULL)
                Some(0.0)      // Exactly zero (should become NULL)
            ],
            aliq_cof => [
                Some(7.60),     // Standard rate (kept)
                Some(0.0001),   // Exactly on threshold (kept)
                Some(-0.00003), // Rounds to -0.0000 (should become NULL)
                Some(0.0002),   // Above threshold (kept)
                None            // Existing NULL (should remain NULL)
            ],
            valor_bc => [
                Some(150.53216), // Should round to 150.5322 (kept)
                Some(-0.0001),   // Absolute value is on threshold (kept)
                Some(0.0),       // Exactly zero (should become NULL)
                Some(0.00005),   // Rounds to 0.0001 (should be kept due to rounding up)
                None             // Existing NULL (should remain NULL)
            ],
            "RBNC_Tributada" => [Some(10.0), None, None, None, None],
            "RBNC_NTributada" => [Some(20.0), None, None, None, None],
            "RBNC_Exportação" => [Some(30.0), None, None, None, None],
            "RecBrutaNCumulativa" => [Some(40.0), None, None, None, None],
            "RecBrutaCumulativa" => [Some(50.0), None, None, None, None],
            "ReceitaBrutaTotal" => [Some(60.0), None, None, None, None],
        ]?;

        println!("df_input: {df_input}");

        // Process through the optimized formatar_valores function
        let lazyframe = df_input.lazy();
        let result_df = formatar_valores(lazyframe).collect()?;

        // Construct the expected outcome
        let df_expected = df![
            aliq_pis => [
                Some(1.6535), // Rounded up
                Some(0.0001), // Kept
                None,         // Discarded (under threshold)
                None,         // Kept as NULL
                None          // Discarded (under threshold)
            ],
            aliq_cof => [
                Some(7.60),   // Kept
                Some(0.0001), // Kept
                None,         // Discarded (under threshold)
                Some(0.0002), // Kept
                None          // Kept as NULL
            ],
            valor_bc => [
                Some(150.5322), // Rounded up
                Some(-0.0001),  // Kept (absolute value >= threshold)
                None,           // Discarded (under threshold)
                Some(0.0001),   // Kept (rounded up to 0.0001, which is >= threshold)
                None            // Kept as NULL
            ],
            "RBNC_Tributada" => [Some(10.0), None, None, None, None],
            "RBNC_NTributada" => [Some(20.0), None, None, None, None],
            "RBNC_Exportação" => [Some(30.0), None, None, None, None],
            "RecBrutaNCumulativa" => [Some(40.0), None, None, None, None],
            "RecBrutaCumulativa" => [Some(50.0), None, None, None, None],
            "ReceitaBrutaTotal" => [Some(60.0), None, None, None, None],
        ]?;

        println!("result_df: {result_df}");

        // Assert that both the schema types and values match exactly
        assert_eq!(result_df, df_expected);

        Ok(())
    }
}

/// Run tests with:
/// cargo test -- --show-output tests_base_liquida_das_linhas_de_credito
#[cfg(test)]
#[path = "tests/base_liquida_das_linhas_de_credito.rs"]
mod tests_base_liquida_das_linhas_de_credito;

/// Run tests with:
/// cargo test -- --show-output tests_devolucao_de_vendas
#[cfg(test)]
#[path = "tests/devolucao_de_vendas.rs"]
mod tests_devolucao_de_vendas;
