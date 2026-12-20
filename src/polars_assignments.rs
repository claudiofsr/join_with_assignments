use polars::prelude::*;

use crate::{
    AllCorrelations, DataFrameExtension, EXPLODE_OPTIONS, JoinResult, LazyFrameExtension,
    Side::{self, Left, Middle, Right},
    args::Arguments,
    coluna, formatar_ncm_expr, get_lazyframe_from_csv, get_opt_vectuples, get_option_assignments,
    get_output_as_uint64, normalizar_chave,
};

/// Use Polars to get dataframe after Munkres assignments
///
/// A `DataFrame` is built upon a `Vec<Series>` where the `Series` have the same length.
///
/// [polars-core-version/src/frame/mod.rs]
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

    let all_correlations: AllCorrelations = get_vec_from_assignments(&dataframe_joinned)?;
    let df_correlation: DataFrame = make_df_correlation(all_correlations)?;

    let lazyframe_c: LazyFrame =
        join_with_interline_correlations(lazyframe_a, lazyframe_b, df_correlation)?;

    let df_final: DataFrame = check_correlation_between_dataframes(lazyframe_c)?;

    println!("df_final: {df_final}\n");

    Ok(df_final.sort_by_columns(None)?)
}

/// Formatar colunas a fim de realizar comparações e somas de valores.
///
/// Aplicável aos dois lados: `Left` (EFD) e `Right` (Documentos Fiscais).
fn formatar_lazyframe(lazyframe: LazyFrame, side: Side) -> JoinResult<LazyFrame> {
    let count_lines = coluna(side, "count_lines");
    let chave = coluna(side, "chave");
    let ncm = coluna(side, "ncm");

    let lazyframe: LazyFrame = lazyframe
        .with_column(col(count_lines).cast(DataType::UInt64))
        .with_column(normalizar_chave(chave))
        .with_column(formatar_ncm_expr(ncm))
        .round_float_columns(2);

    // Lazy operations don’t execute until we call .collect()?.
    Ok(lazyframe.collect()?.lazy())
}

/// Análise de Chaves (NFe, CTe) ou da união de (CNPJ + Num Doc Fiscal)
/// de arquivos da EFD escriturado pelo contribuinte.
fn groupby_fazyframe_a(lazyframe: LazyFrame) -> PolarsResult<LazyFrame> {
    let periodo_de_apuracao: &str = coluna(Left, "pa");
    let chave = coluna(Left, "chave");
    let count_lines = coluna(Left, "count_lines");
    let valor_item = coluna(Left, "valor_item");
    let period_count = "Nº de Períodos";

    let lf_groupby_chave_efd: LazyFrame = lazyframe
        .clone()
        .select([
            col(periodo_de_apuracao),
            col(chave),
            col(count_lines),
            col(valor_item),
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
            col(valor_item).alias("Valores dos Itens da Nota Fiscal EFD"),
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
                // Count how many unique accounting periods each key appears in
                col(periodo_de_apuracao)
                    .unique()
                    .count()
                    .alias(period_count),
                col("Valores dos Itens da Nota Fiscal EFD").explode(EXPLODE_OPTIONS),
                col("Valores dos Itens da Nota Fiscal EFD")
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
    let chave = coluna(Right, "chave");
    let origem = coluna(Right, "origem");
    let count_lines = coluna(Right, "count_lines");
    let valor_item = coluna(Right, "valor_item");

    let pattern: Expr = lit(r"(?i)NFe"); // regex
    let is_nfe: Expr = col(origem).str().contains(pattern, false);

    let lf_groupby_chave_nfe: LazyFrame = lazyframe
        .select([col(chave), col(origem), col(count_lines), col(valor_item)])
        .filter(col(chave).is_not_null())
        .filter(col(count_lines).is_not_null())
        .filter(col(valor_item).is_not_null())
        .filter(when(is_nfe).then(col(valor_item).gt(0)).otherwise(true))
        .group_by([col(chave)])
        .agg([
            col(count_lines),
            col(valor_item).alias("Valores dos Itens da Nota Fiscal NFE"),
        ]);

    println!("Group information according to column '{chave}'");
    println!(
        "groupby_fazyframe_b (informações da RFB):\n{}\n",
        lf_groupby_chave_nfe.clone().collect()?
    );

    Ok(lf_groupby_chave_nfe)
}

/// Joins two LazyFrames, applies a custom UDF for Munkres assignments, and collects the result into a DataFrame.
///
/// This function performs an inner join on `lazyframe_a` and `lazyframe_b` based on a common "chave" (key) column.
/// After the join, it calculates Munkres assignments between list-type columns
/// "Valores dos Itens da Nota Fiscal EFD" and "Valores dos Itens da Nota Fiscal NFE"
/// and adds the results as a new column "Munkres Assignments".
///
/// # Arguments
/// * `lazyframe_a` - The left LazyFrame.
/// * `lazyframe_b` - The right LazyFrame.
///
/// # Returns
/// A `Result` containing the joined and processed DataFrame or a `PolarsError` if any operation fails.
fn join_lazyframes(lazyframe_a: LazyFrame, lazyframe_b: LazyFrame) -> PolarsResult<DataFrame> {
    let chave_efd: &str = coluna(Left, "chave");
    let chave_nfe: &str = coluna(Right, "chave");

    let dataframe: DataFrame = lazyframe_a
        .join(
            lazyframe_b,
            [col(chave_efd)], // Join key from the left DataFrame
            [col(chave_nfe)], // Join key from the right DataFrame
            // Retornar apenas as linhas que têm correspondências em AMBOS os LazyFrames
            JoinType::Inner.into(),
        )
        .with_column(apply_munkres_assignments(
            "Valores dos Itens da Nota Fiscal EFD",
            "Valores dos Itens da Nota Fiscal NFE",
            "Munkres Assignments",
        )?)
        .collect()?;

    println!(
        "dataframe_joinned = lazyframe_a.join(lazyframe_b, [...], JoinType::Inner)\n{dataframe}\n"
    );

    Ok(dataframe)
}

/// Applies the "Munkres Assignments" logic between two columns of List Series.
///
/// This function returns a Polars [`Expr`] that can be used in `.with_column()` or
/// `.with_columns()` pipelines. It wraps both input columns in a `Struct` to process
/// them row-by-row inside an element-wise mapping closure.
///
/// # Arguments
///
/// * `column_name_efd` - The name of the left column (e.g., EFD).
/// * `column_name_nfe` - The name of the right column (e.g., NFE).
/// * `output_alias` - The name of the resulting assignment column.
///
/// # Returns
///
/// A `PolarsResult<Expr>` containing the structured Munkres assignment expression.
fn apply_munkres_assignments(
    column_name_efd: &str,
    column_name_nfe: &str,
    output_alias: &str,
) -> PolarsResult<Expr> {
    // Clone the strings so the moving closure can capture and own them safely.
    // This ensures they remain valid throughout the lazy expression evaluation.
    let col_efd_owned = column_name_efd.to_string();
    let col_nfe_owned = column_name_nfe.to_string();
    let output_alias_owned = output_alias.to_string();

    Ok(
        as_struct([col(column_name_efd), col(column_name_nfe)].to_vec())
            .apply(
                // Use 'move' to transfer ownership of cloned strings into the closure.
                move |col: Column| -> PolarsResult<Column> {
                    // Downcast to struct to access individual columns
                    let struct_chunked: &StructChunked = col.struct_()?;

                    // Get the individual Series (columns) from the struct by their names
                    let ser_efd: Series = struct_chunked.field_by_name(&col_efd_owned)?;
                    let ser_nfe: Series = struct_chunked.field_by_name(&col_nfe_owned)?;

                    // Extract list representations
                    let list_efd = ser_efd.list()?;
                    let list_nfe = ser_nfe.list()?;

                    // Capture original column names to preserve schema metadata
                    let name_efd = ser_efd.name().clone();
                    let name_nfe = ser_nfe.name().clone();

                    // Map lists row-by-row, pairing elements via Munkres assignment
                    let vec_series: Vec<Option<Series>> = list_efd
                        .iter()
                        .zip(list_nfe.iter())
                        .map(|(opt_arr_efd, opt_arr_nfe)| {
                            match (opt_arr_efd, opt_arr_nfe) {
                                (Some(arr_efd), Some(arr_nfe)) => {
                                    // Safe closure to convert Arrow array to Series and calculate
                                    let run = || -> Option<Series> {
                                        let s_efd =
                                            Series::from_arrow(name_efd.clone(), arr_efd).ok()?;
                                        let s_nfe =
                                            Series::from_arrow(name_nfe.clone(), arr_nfe).ok()?;
                                        get_option_assignments(&s_efd, &s_nfe)
                                    };
                                    run()
                                }
                                _ => None,
                            }
                        })
                        .collect();

                    // Create a new Series from the calculated Munkres assignments
                    let new_series = Series::new("New".into(), vec_series);
                    Ok(new_series.into_column())
                },
                // Define the output data type for the new column
                // GetOutput::from_type(DataType::UInt64),
                get_output_as_uint64,
            )
            .alias(&output_alias_owned),
    )
}

/**
Retrieves correlated line tuples from a DataFrame containing assignments.

This function processes a DataFrame where each row potentially represents a key
and associated lists of 'lines_efd', 'lines_nfe', and 'Munkres Assignments'.

It aims to correlate lines between EFD and NFe based on the Munkres assignments.
*/
pub fn get_vec_from_assignments(dataframe: &DataFrame) -> PolarsResult<AllCorrelations> {
    // Define column names using the helper function.
    let chave_col_name = coluna(Left, "chave");
    let count_lines_efd_col_name = coluna(Left, "count_lines");
    let count_lines_nfe_col_name = coluna(Right, "count_lines");
    let assignments_col_name = "Munkres Assignments";

    // Extract Series for each column from the DataFrame.
    // The `?` operator propagates any PolarsError if a column is not found or has an incorrect type.
    let aggregation_str = dataframe.column(chave_col_name)?.str()?; // StringChunked iterator
    let lines_efd_list = dataframe.column(count_lines_efd_col_name)?.list()?; // ListChunked iterator
    let lines_nfe_list = dataframe.column(count_lines_nfe_col_name)?.list()?; // ListChunked iterator
    let assignmen_list = dataframe.column(assignments_col_name)?.list()?; // ListChunked iterator

    // Capture the original column names to preserve logical types and schemas
    let name_efd = lines_efd_list.name().clone();
    let name_nfe = lines_nfe_list.name().clone();
    let name_asg = assignmen_list.name().clone();

    // Zip iterators from the Series. This performs a row-wise, sequential iteration.
    let all_correlations: AllCorrelations = aggregation_str
        .iter() // Starts with `impl PolarsIterator<Item = Option<&str>>`
        .zip(lines_efd_list.iter()) // Zips with `impl PolarsIterator<Item = Option<Box<dyn Array>>>`
        .zip(lines_nfe_list.iter()) // Zips with another `impl PolarsIterator<Item = Option<Box<dyn Array>>>`
        .zip(assignmen_list.iter()) // Zips with the last `impl PolarsIterator<Item = Option<Box<dyn Array>>>`
        .map(|(((opt_key, opt_efd_arr), opt_nfe_arr), opt_asg_arr)| {
            // Safely convert Arrow arrays back to Polars logical Series
            let opt_efd_ser =
                opt_efd_arr.and_then(|arr| Series::from_arrow(name_efd.clone(), arr).ok());
            let opt_nfe_ser =
                opt_nfe_arr.and_then(|arr| Series::from_arrow(name_nfe.clone(), arr).ok());
            let opt_asg_ser =
                opt_asg_arr.and_then(|arr| Series::from_arrow(name_asg.clone(), arr).ok());

            // For each row, call the helper function to process the optional Series data.
            get_opt_vectuples(opt_key, opt_efd_ser, opt_nfe_ser, opt_asg_ser)
        })
        .collect();

    Ok(all_correlations)
}

/// Creates a Polars DataFrame from a collection of optional vectors of correlated lines.
///
/// This function flattens the input structure and organizes the correlated data
/// into three columns: 'chave', 'efd_line_number', and 'nfe_line_number'.
///
/// # Arguments
///
/// * `all_correlations` - A collection (using the `AllCorrelations` type alias)
///   where each element is an `Option` containing a vector of `CorrelatedLines`.
///   This allows handling cases where some groups of correlations might be absent.
///
/// # Returns
///
/// A `PolarsResult<DataFrame>` containing the resulting DataFrame if successful,
/// or a PolarsError if DataFrame creation fails.
fn make_df_correlation(all_correlations: AllCorrelations) -> PolarsResult<DataFrame> {
    let chave = coluna(Left, "chave");
    let efd_line_number = coluna(Left, "count_lines");
    let nfe_line_number = coluna(Right, "count_lines");

    // Pre-allocate vectors with a reasonable capacity to reduce reallocations.
    // Correctly estimate the total number of individual CorrelatedLines.
    let estimated_total_correlations: usize = all_correlations
        .iter()
        .flatten() // Filters out None and unwraps Option<&Vec> to &Vec
        .map(|vec_correlated_lines| vec_correlated_lines.len()) // Gets the length of each inner Vec
        .sum(); // Sums up all lengths

    // Transform a vector of tuples into many vectors
    let mut col_chaves: Vec<String> = Vec::with_capacity(estimated_total_correlations);
    let mut col_lines_efd: Vec<u64> = Vec::with_capacity(estimated_total_correlations);
    let mut col_lines_nfe: Vec<u64> = Vec::with_capacity(estimated_total_correlations);

    // Iterate efficiently, flattening the `Option` and `Vec` structures.
    for correlated_lines_vec in all_correlations.into_iter().flatten() {
        for correlated_lines in correlated_lines_vec {
            col_chaves.push(correlated_lines.chave);
            col_lines_efd.push(correlated_lines.line_efd);
            col_lines_nfe.push(correlated_lines.line_nfe);
        }
    }

    // Create the DataFrame using the df! macro with correct column names.
    let df_correlation: DataFrame = df! {
        chave => &col_chaves,
        efd_line_number => &col_lines_efd,
        nfe_line_number => &col_lines_nfe,
    }?;

    println!("Dataframe with correlations between rows of two tables.");
    println!("df_correlation:\n{df_correlation}\n");

    Ok(df_correlation)
}

fn join_with_interline_correlations(
    lf_a: LazyFrame,
    lf_b: LazyFrame,
    df_correlation: DataFrame,
) -> PolarsResult<LazyFrame> {
    let chave_a: &str = coluna(Left, "chave");
    let chave_b: &str = coluna(Right, "chave");

    let count_lines_a: &str = coluna(Left, "count_lines");
    let count_lines_b: &str = coluna(Right, "count_lines");

    // Com JoinType::Left, a coluna do lado esquerdo (chave_a de df_correlation) é mantida,
    // e a coluna correspondente do lado direito (chave_b de lf_b) é descartada.

    // First join: correlation data with lf_b
    let lf_b_with_correlation: LazyFrame = df_correlation
        .lazy()
        .join(
            // Duplicate columns before join()
            lf_b.with_column(col(chave_b).alias(chave_a)),
            [col(chave_a), col(count_lines_b)], // Join key(s) for the left side (df_correlation)
            [col(chave_a), col(count_lines_b)], // Join key(s) for the right side (lf_b)
            JoinType::Left.into(),
        )
        .drop_columns(&[count_lines_b])?;

    // Add two empty string columns to lf_a
    let lf_a_prepared = lf_a.with_columns([
        lit(NULL)
            .alias(coluna(Middle, "verificacao"))
            .cast(DataType::String),
        lit(NULL)
            .alias(coluna(Middle, "glosar"))
            .cast(DataType::String),
    ]);

    // Second join: prepared lf_a with the result of the first join
    // We join on `chave_a` and `count_lines_a` from both sides.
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

/// Run tests with:
/// cargo test -- --show-output tests_assignments
#[cfg(test)]
#[path = "tests/assignments.rs"]
mod tests_assignments;

/// Run tests with:
/// cargo test -- --show-output tests_formatar_lazyframe
#[cfg(test)]
#[path = "tests/formatar_lazyframe.rs"]
mod tests_formatar_lazyframe;

/// Run tests with:
/// cargo test -- --show-output tests_chave_alfanumerica
#[cfg(test)]
#[path = "tests/chave_alfanumerica.rs"]
mod tests_chave_alfanumerica;

/// Run tests with:
/// cargo test -- --show-output tests_assignments_safeguards
#[cfg(test)]
#[path = "tests/assignments_safeguards.rs"]
mod tests_assignments_safeguards;
