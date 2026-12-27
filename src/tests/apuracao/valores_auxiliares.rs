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
