use polars::prelude::*;

use chrono::{
    Datelike, // let year = naive_date.year(); let month = naive_date.month();
    Months,
    NaiveDate,
};

use crate::{
    Arguments, JoinResult, Side::Left, coluna, get_output_as_date, operacoes_de_entrada_ou_saida,
};

/// Nome da coluna temporária com o primeiro Período de Apuração do arquivo.
pub const PERIODO_DE_APURACAO_INICIAL: &str = "Período de Apuração Inicial";

/// Nome da coluna temporária com o último Período de Apuração do arquivo.
pub const PERIODO_DE_APURACAO_FINAL: &str = "Período de Apuração Final";

/// Colunas temporárias: `Período de Apuração Inicial` e `Período de Apuração Final`.
///
/// Adicionar estas 2 colunas temporárias para analisar_situacao02.
pub fn adicionar_coluna_periodo_de_apuracao_inicial_e_final(
    lazyframe: LazyFrame,
    args: &Arguments,
) -> JoinResult<LazyFrame> {
    let periodo_de_apuracao: &str = coluna(Left, "pa"); // "Período de Apuração",
    let pa_ini: &str = PERIODO_DE_APURACAO_INICIAL;
    let pa_fim: &str = PERIODO_DE_APURACAO_FINAL;

    let dt_start: Option<u32> = args.date_start;
    let dt_final: Option<u32> = args.date_final;

    // O Polars ignora valores nulos em funções de agregação como .min() e .max().
    // Portanto, ao adicionar as colunas de período inicial e final:

    let lf_result: LazyFrame = lazyframe
        .with_column(
            when(operacoes_de_entrada_ou_saida()?)
                // O .min() ignorará os nulos que criamos para as somas,
                // pegando apenas os meses reais (1 a 12).
                .then(col(periodo_de_apuracao).min())
                .otherwise(lit(NULL)) // replace by null
                .alias(pa_ini),
        )
        .with_column(
            when(operacoes_de_entrada_ou_saida()?)
                .then(col(periodo_de_apuracao).max())
                .otherwise(lit(NULL)) // replace by null
                .alias(pa_fim),
        )
        .with_column(
            // Subtrair 62 dias, aproximadamente dois meses
            // col(pa_ini) - chrono::Duration::days(62).lit()
            col(pa_ini).apply(
                move |col: Column| deslocar_meses(col, -2, dt_start),
                // GetOutput::from_type(DataType::Date),
                get_output_as_date,
            ),
        )
        .with_column(
            // Adicionar 31 dias, aproximadamente um mês
            // col(pa_fim) + chrono::Duration::days(31).lit()
            col(pa_fim).apply(
                move |col: Column| deslocar_meses(col, 1, dt_final),
                // GetOutput::from_type(DataType::Date),
                get_output_as_date,
            ),
        );

    //println!("lazyframe: {:?}", lz.clone().collect()?);

    Ok(lf_result)
}

/// Desloca cada data da coluna em `meses` (negativo: subtrai; positivo: soma).
///
/// O dia é sempre normalizado para 1. Se `dt` (formato `yyyymm`) é informado,
/// ele substitui o ano e o mês de todas as datas antes do deslocamento.
fn deslocar_meses(col: Column, meses: i32, dt: Option<u32>) -> Result<Column, PolarsError> {
    if col.dtype() != &DataType::Date {
        return Err(PolarsError::InvalidOperation(
            format!("Not supported for Series with DataType {:?}", col.dtype()).into(),
        ));
    }

    let delta = Months::new(meses.unsigned_abs());

    // Polars does not have a FromIterator implementation on Series from an iterator of NaiveDate's.
    // https://stackoverflow.com/questions/76297868/convert-str-to-naivedate-datatype-in-rust-polars
    let datas: Vec<Option<NaiveDate>> = col
        .date()?
        .as_date_iter()
        .map(|opt_naive_date: Option<NaiveDate>| {
            opt_naive_date.and_then(|naive_date| {
                let (year, month) = get_year_and_month(naive_date, dt);
                let primeiro_dia = NaiveDate::from_ymd_opt(year, month, 1)?;

                if meses < 0 {
                    primeiro_dia.checked_sub_months(delta)
                } else {
                    primeiro_dia.checked_add_months(delta)
                }
            })
        })
        .collect();

    Ok(Column::new(col.name().clone(), datas))
}

fn get_year_and_month(naive_date: NaiveDate, dt: Option<u32>) -> (i32, u32) {
    match dt {
        Some(number) => {
            // number format: yyyymm
            // Example: 202308
            let year: i32 = (number / 100) as i32;
            let month: u32 = number % 100;
            // println!("year: {year} ; month: {month}");
            (year, month)
        }
        None => {
            let year: i32 = naive_date.year();
            let month: u32 = naive_date.month();
            // println!("year: {year} ; month: {month}");
            (year, month)
        }
    }
}

#[cfg(test)]
mod tests_deslocar_meses {
    use super::*;

    fn data(ano: i32, mes: u32, dia: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(ano, mes, dia).expect("data válida")
    }

    fn coluna_de_datas() -> Column {
        Column::new(
            "pa".into(),
            vec![Some(data(2024, 3, 15)), None, Some(data(2024, 1, 31))],
        )
    }

    fn datas_de(coluna: &Column) -> Vec<Option<NaiveDate>> {
        coluna.date().unwrap().as_date_iter().collect()
    }

    #[test]
    fn subtrai_meses_e_normaliza_o_dia() {
        let resultado = deslocar_meses(coluna_de_datas(), -2, None).unwrap();

        assert_eq!(
            datas_de(&resultado),
            vec![Some(data(2024, 1, 1)), None, Some(data(2023, 11, 1))]
        );
    }

    #[test]
    fn soma_meses_e_normaliza_o_dia() {
        let resultado = deslocar_meses(coluna_de_datas(), 1, None).unwrap();

        assert_eq!(
            datas_de(&resultado),
            vec![Some(data(2024, 4, 1)), None, Some(data(2024, 2, 1))]
        );
    }

    #[test]
    fn data_fixa_yyyymm_substitui_ano_e_mes() {
        let resultado = deslocar_meses(coluna_de_datas(), -2, Some(202308)).unwrap();

        assert_eq!(
            datas_de(&resultado),
            vec![Some(data(2023, 6, 1)), None, Some(data(2023, 6, 1))]
        );
    }

    #[test]
    fn tipo_diferente_de_date_retorna_erro() {
        let texto = Column::new("pa".into(), ["2024-01-01"]);

        assert!(deslocar_meses(texto, 1, None).is_err());
    }
}
