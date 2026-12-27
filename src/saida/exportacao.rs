use crate::{
    Side::Left, coluna, descricao_da_natureza_da_bc_dos_creditos, descricao_da_origem,
    descricao_do_cst, descricao_do_mes, descricao_do_tipo_de_credito,
    descricao_do_tipo_de_operacao, get_output_as_string,
};
use polars::prelude::*;
use std::{collections::HashSet, fs::File, path::PathBuf};

/// Formata o DataFrame para gravação (CSV ou Parquet).
///
/// A descrição do CST é adicionada apenas na aba de "Itens de Docs Fiscais":
/// verifica-se, sem diferenciar maiúsculas de minúsculas, se `basename` contém "itens".
fn formatar_para_saida(df: &DataFrame, basename: &str) -> PolarsResult<DataFrame> {
    let is_itens = basename.to_lowercase().contains("itens");
    format_dataframe(df, is_itens)
}

/// Grava o DataFrame em arquivo CSV.
pub fn write_csv(df: &DataFrame, basename: &str, delimiter: char) -> PolarsResult<()> {
    let mut filepath = PathBuf::from(basename);
    filepath.set_extension("csv");
    println!("Write DataFrame to {filepath:?}\n");

    let mut df_formated = formatar_para_saida(df, basename)?;
    println!("{df_formated}\n");

    let mut output_csv: File = File::create(filepath)?;

    CsvWriter::new(&mut output_csv)
        .with_separator(delimiter as u8)
        .include_header(true)
        .with_quote_style(QuoteStyle::Necessary)
        .finish(&mut df_formated)?;

    Ok(())
}

/// Formata o DataFrame aplicando descrições categóricas.
/// O parâmetro `incluir_cst` permite condicionalmente descrever o CST.
pub fn format_dataframe(data_frame: &DataFrame, incluir_cst: bool) -> PolarsResult<DataFrame> {
    type DescricaoFn = fn(Column) -> PolarsResult<Column>;

    let current_cols_set: HashSet<PlSmallStr> =
        data_frame.get_column_names_owned().into_iter().collect();

    // Lista base de transformações comuns
    let mut transformations: Vec<(&str, DescricaoFn)> = vec![
        (coluna(Left, "pa_mes"), descricao_do_mes),
        (coluna(Left, "tipo_operacao"), descricao_do_tipo_de_operacao),
        (coluna(Left, "tipo_cred"), descricao_do_tipo_de_credito),
        (
            coluna(Left, "natureza"),
            descricao_da_natureza_da_bc_dos_creditos,
        ),
        (coluna(Left, "origem"), descricao_da_origem),
    ];

    // Adiciona CST apenas se solicitado (ex: para a aba de Itens)
    if incluir_cst {
        transformations.push((coluna(Left, "cst"), descricao_do_cst));
    }

    let exprs: Vec<Expr> = transformations
        .into_iter()
        .filter(|(name, _)| current_cols_set.contains(&PlSmallStr::from_str(name)))
        .map(|(name, func)| col(name).apply(func, get_output_as_string))
        .collect();

    if exprs.is_empty() {
        return Ok(data_frame.clone());
    }

    data_frame.clone().lazy().with_columns(exprs).collect()
}

/// Grava o DataFrame em arquivo Parquet.
pub fn write_pqt(df: &DataFrame, basename: &str) -> PolarsResult<()> {
    let mut filepath = PathBuf::from(basename);
    filepath.set_extension("parquet");
    println!("Write DataFrame to {filepath:?}\n");

    let mut df_formated = formatar_para_saida(df, basename)?;

    let mut output_parquet: File = File::create(filepath)?;

    ParquetWriter::new(&mut output_parquet)
        .with_statistics(StatisticsOptions::default())
        .set_parallel(true)
        .finish(&mut df_formated)?;

    Ok(())
}

#[cfg(test)]
#[path = "../tests/saida/formatar_para_saida.rs"]
mod tests_formatar_para_saida;
