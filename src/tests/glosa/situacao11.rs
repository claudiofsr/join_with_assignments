use super::*;

#[test]
fn situacao11_glosa_beneficios_da_mao_de_obra_e_preserva_seguro_de_insumos_e_bens() -> JoinResult<()>
{
    configure_the_environment();

    let tipo_operacao = coluna(Left, "tipo_operacao");
    let cst = coluna(Left, "cst");
    let natureza = coluna(Left, "natureza");
    let item_desc = coluna(Left, "item_desc");
    let contabil = coluna(Left, "contabil");
    let valor_bc = coluna(Left, "valor_bc");
    let glosar = coluna(Middle, "glosar");

    let descricoes = [
        "VALE REFEICAO FUNCIONARIOS",
        "SEGURO DE VIDA EM GRUPO",
        "SEGURO DO FRETE DE INSUMOS",
        "SEGURO PATRIMONIAL DA FABRICA",
        "MATERIA PRIMA",
        "VALE TRANSPORTE DO EMPREGADO",
    ];
    let n = descricoes.len();
    let glosas: Vec<Option<&str>> = vec![None; n];

    let dataframe: DataFrame = df![
        tipo_operacao => vec![1i32; n],
        cst => vec![50i32; n],
        natureza => vec![2i32; n],
        item_desc => descricoes.to_vec(),
        contabil => vec!["CUSTO"; n],
        valor_bc => vec![100.0f64; n],
        glosar => &glosas,
    ]?;

    let resultado: DataFrame = analisar_situacao11(dataframe.lazy())?.collect()?;

    let bases: Vec<Option<f64>> = resultado.column(valor_bc)?.f64()?.iter().collect();
    assert_eq!(
        bases,
        vec![
            Some(0.0),
            Some(0.0),
            Some(100.0),
            Some(100.0),
            Some(100.0),
            Some(100.0)
        ]
    );

    Ok(())
}
