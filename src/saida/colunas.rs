use crate::{
    Arguments, DataFrameExtension,
    Side::{Left, Middle},
    coluna,
};
use polars::prelude::*;
use std::collections::HashSet;

pub enum Frame {
    Lazy(Box<LazyFrame>),
    Data(DataFrame),
}

/// Copia a base de cálculo declarada (origem) para o DataFrame auditado (resultado),
/// renomeia a coluna auditada e ordena as colunas.
pub fn integrate_and_sort_column(
    df_source: DataFrame,
    mut df_result: DataFrame,
) -> PolarsResult<DataFrame> {
    // Nomes das colunas
    let valor_bc: &str = coluna(Left, "valor_bc");
    let valor_bc_auditado: &str = coluna(Left, "valor_bc_auditado");

    // 1. Seleciona a coluna no DataFrame de origem.
    //    Clonar a Series é barato, pois usa ponteiros Arc.
    let column_to_add = df_source.column(valor_bc)?.clone();

    // 2. No resultado: renomeia, acrescenta a coluna e ordena.
    let df_final: DataFrame = df_result
        .rename(
            valor_bc,                 // nome original
            valor_bc_auditado.into(), // novo nome
        )?
        .with_column(column_to_add)?
        .sort_by_columns(Some("sort_by_columns:"))?;

    Ok(df_final)
}

/// Remove as colunas inteiramente nulas de um DataFrame ou LazyFrame.
pub fn remove_null_columns(frame: Frame) -> PolarsResult<DataFrame> {
    // Coleta se for lazy; caso contrário, usa o DataFrame diretamente.
    let df: DataFrame = match frame {
        Frame::Lazy(lz) => lz.collect()?,
        Frame::Data(df) => df,
    };

    // Colunas mantidas em qualquer hipótese
    let pa_mes: &str = coluna(Left, "pa_mes"); // "Mês do Período de Apuração"
    let glosar: &str = coluna(Middle, "glosar"); // "Glosar Base de Cálculo de PIS/PASEP e COFINS"

    let mandatory_columns = [pa_mes, glosar];

    // HashSet para consulta eficiente das colunas obrigatórias.
    let mandatory_set: HashSet<&str> = mandatory_columns.into_iter().collect();

    // Determina as colunas mantidas.
    let columns_to_keep: Vec<&str> = df
        .columns()
        .iter()
        .filter_map(|col| {
            let name = col.name().as_str();
            // Mantém se for obrigatória ou se tiver algum valor não nulo.
            if mandatory_set.contains(name) || col.is_not_null().any() {
                Some(name) // mantém a coluna
            } else {
                None // descarta: inteiramente nula e não obrigatória
            }
        })
        .collect(); // coleta os nomes mantidos

    // Seleciona somente as colunas desejadas.
    df.select(columns_to_keep)
}

/// Remove as colunas inteiramente nulas, conforme os argumentos.
pub fn conditionally_remove_null_columns(
    data_frame: DataFrame,
    args: &Arguments,
) -> PolarsResult<DataFrame> {
    if !args.keep_null_columns {
        remove_null_columns(Frame::Data(data_frame))
    } else {
        Ok(data_frame)
    }
}

#[cfg(test)]
#[path = "../tests/saida/remove_null_columns.rs"]
mod tests_remove_null_columns;
