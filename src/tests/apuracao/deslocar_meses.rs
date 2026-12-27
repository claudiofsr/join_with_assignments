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
