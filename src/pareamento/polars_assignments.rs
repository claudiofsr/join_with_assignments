use polars::prelude::*;

use super::{
    GRUPO_BASE_ZERO, GRUPO_ZERO_LC224, NOTA_DO_PAREAMENTO, VALORES_EFD, VALORES_NFE,
    correlacionar_linhas,
};
use crate::{
    Arguments, DataFrameExtension, EXPLODE_OPTIONS, JoinResult, LazyFrameExtension,
    Side::{self, Left, Middle, Right},
    coluna, formatar_ncm_expr, get_lazyframe_from_csv, normalizar_chave,
};

/// Obtém, com o Polars, o DataFrame resultante do pareamento de Munkres.
///
/// Pipeline (resumo):
/// 1. Lê CSVs → LazyFrames com índice de linha (`count_lines`).
/// 2. Formata chaves/NCM e arredonda valores.
/// 3. Agrupa por chave (EFD: período+chave; NF-e: chave) → listas de itens.
/// 4. Inner-join pelas chaves comuns.
/// 5. `correlacionar_linhas` (Munkres + conciliação + descarte de ambiguidade).
/// 6. Reinjeta os pares nas linhas originais e anexa nota de verificação.
///
/// Um `DataFrame` é formado por colunas de mesmo comprimento.
///
/// Colunas auxiliares `GRUPO_*` são preservadas até `glosar_bc` (Situação 03).
pub fn get_dataframe_after_assignments(args: &Arguments) -> JoinResult<DataFrame> {
    let count_lines_left = coluna(Left, "count_lines");
    let count_lines_right = coluna(Right, "count_lines");

    println!("Read LazyFrame from CSV files.");
    let lazyframe_a: LazyFrame =
        get_lazyframe_from_csv(args.file1.clone(), args.delimiter_input_1, Left)?
            .with_row_index(count_lines_left, Some(0u32));
    let lazyframe_b: LazyFrame =
        get_lazyframe_from_csv(args.file2.clone(), args.delimiter_input_2, Right)?
            .with_row_index(count_lines_right, Some(0u32));

    println!("Format the columns to perform comparisons and sum values.\n");
    let lazyframe_a: LazyFrame = formatar_lazyframe(lazyframe_a, Left)?;
    let lazyframe_b: LazyFrame = formatar_lazyframe(lazyframe_b, Right)?;

    let lazy_groupby_a: LazyFrame = groupby_fazyframe_a(lazyframe_a.clone())?;
    let lazy_groupby_b: LazyFrame = groupby_fazyframe_b(lazyframe_b.clone())?;

    let dataframe_joinned: DataFrame = join_lazyframes(lazy_groupby_a.clone(), lazy_groupby_b)?;

    let df_correlation: DataFrame = correlacionar_linhas(&dataframe_joinned)?;

    let lazyframe_c: LazyFrame =
        join_with_interline_correlations(lazyframe_a, lazyframe_b, df_correlation)?;

    let df_verificado: DataFrame = check_correlation_between_dataframes(lazyframe_c)?;
    let df_final: DataFrame = anexar_nota_do_pareamento(df_verificado)?;

    println!("df_final: {df_final}\n");

    // Preserva colunas auxiliares de segurança até glosar_bc (analisar_situacao03).
    let extras: Vec<Column> = [GRUPO_BASE_ZERO, GRUPO_ZERO_LC224]
        .into_iter()
        .filter_map(|nome| df_final.column(nome).ok().cloned())
        .collect();
    let mut df_ordenado = df_final.sort_by_columns(None)?;
    for col_extra in extras {
        df_ordenado.with_column(col_extra)?;
    }

    Ok(df_ordenado)
}

/// Formatar colunas a fim de realizar comparações e somas de valores.
///
/// Aplicável aos dois lados: `Left` (EFD) e `Right` (Documentos Fiscais).
/// O `collect` materializa o plano lazy uma vez; o retorno re-embrulha em LazyFrame
/// para os groupbys subsequentes.
fn formatar_lazyframe(lazyframe: LazyFrame, side: Side) -> JoinResult<LazyFrame> {
    let count_lines = coluna(side, "count_lines");
    let chave = coluna(side, "chave");
    let ncm = coluna(side, "ncm");

    let lazyframe: LazyFrame = lazyframe
        .with_column(col(count_lines).cast(DataType::UInt64))
        .with_column(normalizar_chave(chave))
        .with_column(formatar_ncm_expr(ncm))
        .round_float_columns(2);

    // Operações lazy só são executadas ao chamar .collect().
    Ok(lazyframe.collect()?.lazy())
}

/// Seleciona `nome` se existir no schema; caso contrário cria literal nulo com `dtype`.
fn coluna_ou_nula(schema: &Schema, nome: &str, dtype: DataType) -> Expr {
    if schema.contains(nome) {
        col(nome).cast(dtype)
    } else {
        lit(NULL).cast(dtype).alias(nome)
    }
}

/// Análise de Chaves (NFe, CTe) ou da união de (CNPJ + Num Doc Fiscal)
/// de arquivos da EFD escriturado pelo contribuinte.
fn groupby_fazyframe_a(lazyframe: LazyFrame) -> PolarsResult<LazyFrame> {
    let schema = lazyframe.clone().collect_schema()?;
    let periodo_de_apuracao: &str = coluna(Left, "pa");
    let chave = coluna(Left, "chave");
    let count_lines = coluna(Left, "count_lines");
    let valor_item = coluna(Left, "valor_item");
    let ncm = coluna(Left, "ncm");
    let item_desc = coluna(Left, "item_desc");
    let period_count = "Nº de Períodos";

    let lf_groupby_chave_efd: LazyFrame = lazyframe
        .clone()
        .select([
            col(periodo_de_apuracao),
            col(chave),
            col(count_lines),
            col(valor_item),
            col(ncm),
            coluna_ou_nula(&schema, item_desc, DataType::String),
        ])
        .filter(col(periodo_de_apuracao).is_not_null())
        .filter(col(chave).is_not_null())
        .filter(col(count_lines).is_not_null())
        .filter(col(valor_item).is_not_null())
        // Obter possível escrituração na EFD da mesma chave em múltiplos períodos.
        // Agrupar por col(periodo_de_apuracao) e col(chave).
        .group_by([col(periodo_de_apuracao), col(chave)])
        .agg([
            col(count_lines),
            col(valor_item).alias(VALORES_EFD),
            col(ncm),
            col(item_desc),
        ]);

    println!("Group information according to column '{periodo_de_apuracao}' and '{chave}'");
    println!(
        "groupby_fazyframe_a (informações da EFD):\n{}\n",
        lf_groupby_chave_efd.clone().collect()?
    );

    println!(
        "groupby_fazyframe_a (chaves utilizadas em múltiplos períodos):\n{}\n",
        lf_groupby_chave_efd
            .clone()
            .group_by([col(chave)])
            .agg([
                // Conta em quantos Períodos de Apuração distintos cada chave aparece.
                col(periodo_de_apuracao)
                    .unique()
                    .count()
                    .alias(period_count),
                col(VALORES_EFD).explode(EXPLODE_OPTIONS),
                col(VALORES_EFD)
                    .explode(EXPLODE_OPTIONS)
                    .sum()
                    .alias("Soma dos Valores dos Itens"),
            ])
            .filter(col(period_count).gt(1))
            .collect()?
    );

    Ok(lf_groupby_chave_efd)
}

/// Análise de Chaves (NFe, CTe) de arquivos da RFB que podem ser consultados
/// em `www.nfe.fazenda.gov.br` ou em `www.cte.fazenda.gov.br`.
fn groupby_fazyframe_b(lazyframe: LazyFrame) -> PolarsResult<LazyFrame> {
    let schema = lazyframe.clone().collect_schema()?;
    let chave = coluna(Right, "chave");
    let origem = coluna(Right, "origem");
    let count_lines = coluna(Right, "count_lines");
    let valor_item = coluna(Right, "valor_item");
    let ncm = coluna(Right, "ncm");
    let descricao_mercadoria = coluna(Right, "descricao_mercadoria");
    let aliq_pis = coluna(Right, "aliq_pis");
    let aliq_cof = coluna(Right, "aliq_cof");
    let regime_tributario = coluna(Right, "regime_tributario");
    let cfop = coluna(Right, "cfop");

    let pattern: Expr = lit(r"(?i)NFe");
    let is_nfe: Expr = col(origem).str().contains(pattern, false);

    let lf_groupby_chave_nfe: LazyFrame = lazyframe
        .select([
            col(chave),
            col(origem),
            col(count_lines),
            col(valor_item),
            col(ncm),
            coluna_ou_nula(&schema, descricao_mercadoria, DataType::String),
            coluna_ou_nula(&schema, aliq_pis, DataType::Float64),
            coluna_ou_nula(&schema, aliq_cof, DataType::Float64),
            coluna_ou_nula(&schema, regime_tributario, DataType::Int16),
            coluna_ou_nula(&schema, cfop, DataType::Int64),
        ])
        .filter(col(chave).is_not_null())
        .filter(col(count_lines).is_not_null())
        .filter(col(valor_item).is_not_null())
        .filter(when(is_nfe).then(col(valor_item).gt(0)).otherwise(true))
        .group_by([col(chave)])
        .agg([
            col(count_lines),
            col(valor_item).alias(VALORES_NFE),
            col(ncm),
            col(descricao_mercadoria),
            col(aliq_pis),
            col(aliq_cof),
            col(origem),
            col(regime_tributario),
            col(cfop),
        ]);

    println!("Group information according to column '{chave}'");
    println!(
        "groupby_fazyframe_b (informações da RFB):\n{}\n",
        lf_groupby_chave_nfe.clone().collect()?
    );

    Ok(lf_groupby_chave_nfe)
}

/// Une, pela chave, os documentos da EFD (esquerda) e os Documentos Fiscais (direita).
///
/// Somente as chaves presentes nos dois lados são mantidas (Inner join).
fn join_lazyframes(lazyframe_a: LazyFrame, lazyframe_b: LazyFrame) -> PolarsResult<DataFrame> {
    let chave_efd: &str = coluna(Left, "chave");
    let chave_nfe: &str = coluna(Right, "chave");

    let dataframe: DataFrame = lazyframe_a
        .join(
            lazyframe_b,
            [col(chave_efd)],
            [col(chave_nfe)],
            JoinType::Inner.into(),
        )
        .collect()?;

    println!(
        "dataframe_joinned = lazyframe_a.join(lazyframe_b, [...], JoinType::Inner)\n{dataframe}\n"
    );

    Ok(dataframe)
}

/// Reinjeta os pares (count_lines EFD ↔ count_lines NF-e) nas linhas originais.
///
/// Dois joins em sequência:
/// 1. correlação ⟕ lf_b  → traz colunas da NF-e para cada par;
/// 2. lf_a ⟕ resultado   → mantém todas as linhas da EFD (Left).
fn join_with_interline_correlations(
    lf_a: LazyFrame,
    lf_b: LazyFrame,
    df_correlation: DataFrame,
) -> PolarsResult<LazyFrame> {
    let chave_a: &str = coluna(Left, "chave");
    let chave_b: &str = coluna(Right, "chave");

    let count_lines_a: &str = coluna(Left, "count_lines");
    let count_lines_b: &str = coluna(Right, "count_lines");

    // Primeiro join: correlações com lf_b.
    let lf_b_with_correlation: LazyFrame = df_correlation
        .lazy()
        .join(
            lf_b.with_column(col(chave_b).alias(chave_a)),
            [col(chave_a), col(count_lines_b)],
            [col(chave_a), col(count_lines_b)],
            JoinType::Left.into(),
        )
        .drop_columns(&[count_lines_b])?;

    // Acrescenta a lf_a duas colunas de texto vazias.
    let lf_a_prepared = lf_a.with_columns([
        lit(NULL)
            .alias(coluna(Middle, "verificacao"))
            .cast(DataType::String),
        lit(NULL)
            .alias(coluna(Middle, "glosar"))
            .cast(DataType::String),
    ]);

    // Segundo join: lf_a preparado com o resultado do primeiro.
    let final_lf: LazyFrame = lf_a_prepared
        .join(
            lf_b_with_correlation,
            [col(chave_a), col(count_lines_a)],
            [col(chave_a), col(count_lines_a)],
            JoinType::Left.into(),
        )
        .drop_columns(&[count_lines_a])?;

    Ok(final_lf)
}

fn check_correlation_between_dataframes(lazyframe: LazyFrame) -> PolarsResult<DataFrame> {
    let delta: f64 = 0.05;
    let chave_is_null: Expr = col(coluna(Right, "chave")).is_null();

    // Informações da EFD Contribuições
    let ncm_efd: &str = coluna(Left, "ncm"); // "Código NCM",
    let valor_da_bcal_efd: &str = coluna(Left, "valor_bc"); // "Valor da Base de Cálculo das Contribuições";
    let valor_do_item_efd: &str = coluna(Left, "valor_item"); // "Valor Total do Item",

    let verificacao: &str = coluna(Middle, "verificacao"); // "Verificação dos Valores: EFD x Docs Fiscais";

    // Informações de Docs Fiscais NFe/CTe
    let ncm_nfe: &str = coluna(Right, "ncm"); // "Código NCM : NF Item (Todos)"
    let valor_da_nota_proporcional_nfe: &str = coluna(Right, "valor_item"); // "Valor da Nota Proporcional : NF Item (Todos) SOMA";
    let valor_da_base_calculo_icms_nfe: &str = coluna(Right, "valor_bc_icms"); // "ICMS: Base de Cálculo : NF Item (Todos) SOMA"

    let ncm_iguais = col(ncm_efd)
        .is_not_null()
        .and(col(ncm_efd).eq(col(ncm_nfe)));

    let valores_iguais_base_prop: Expr = (col(valor_da_bcal_efd)
        - col(valor_da_nota_proporcional_nfe))
    .abs()
    .lt(lit(delta));
    let valores_iguais_base_icms: Expr = (col(valor_da_bcal_efd)
        - col(valor_da_base_calculo_icms_nfe))
    .abs()
    .lt(lit(delta));
    let valores_iguais_item_prop: Expr = (col(valor_do_item_efd)
        - col(valor_da_nota_proporcional_nfe))
    .abs()
    .lt(lit(delta));
    let valores_iguais_item_icms: Expr = (col(valor_do_item_efd)
        - col(valor_da_base_calculo_icms_nfe))
    .abs()
    .lt(lit(delta));

    let dataframe: DataFrame = lazyframe
        .with_column(
            when(chave_is_null)
                .then(lit(NULL))
                .when(valores_iguais_base_prop)
                .then(lit(
                    "Base de Cálculo das Contribuições == Nota Proporcional",
                ))
                .when(valores_iguais_base_icms)
                .then(lit(
                    "Base de Cálculo das Contribuições == Base de Cálculo do ICMS",
                ))
                .when(valores_iguais_item_prop)
                .then(lit("Valor Total do Item == Nota Proporcional"))
                .when(valores_iguais_item_icms)
                .then(lit("Valor Total do Item == Base de Cálculo do ICMS"))
                .when(ncm_iguais)
                .then(lit("Código NCN da EFD == Código NCM do Doc Fiscal"))
                .otherwise(lit(NULL))
                .alias(verificacao),
        )
        .collect()?;

    Ok(dataframe)
}

/// Acrescenta a observação do pareamento à coluna de verificação.
fn anexar_nota_do_pareamento(dataframe: DataFrame) -> PolarsResult<DataFrame> {
    let verificacao: &str = coluna(Middle, "verificacao");

    let com_nota: Expr = concat_str([col(verificacao), col(NOTA_DO_PAREAMENTO)], " | ", true);

    dataframe
        .lazy()
        .with_column(
            when(col(NOTA_DO_PAREAMENTO).is_null())
                .then(col(verificacao))
                .otherwise(com_nota)
                .alias(verificacao),
        )
        .drop_columns(&[NOTA_DO_PAREAMENTO])?
        .collect()
}

/// Execute os testes com:
/// cargo test -- --show-output tests_assignments
#[cfg(test)]
#[path = "../tests/pareamento/assignments.rs"]
mod tests_assignments;

/// Execute os testes com:
/// cargo test -- --show-output tests_formatar_lazyframe
#[cfg(test)]
#[path = "../tests/pareamento/formatar_lazyframe.rs"]
mod tests_formatar_lazyframe;

/// Execute os testes com:
/// cargo test -- --show-output tests_chave_alfanumerica
#[cfg(test)]
#[path = "../tests/pareamento/chave_alfanumerica.rs"]
mod tests_chave_alfanumerica;

/// Execute os testes com:
/// cargo test -- --show-output tests_assignments_safeguards
#[cfg(test)]
#[path = "../tests/pareamento/assignments_safeguards.rs"]
mod tests_assignments_safeguards;
