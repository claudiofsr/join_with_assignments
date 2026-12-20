use super::*;

/// Chave fictícia de documento existente (não consta da lista de inexistentes).
const CHAVE_EXISTENTE_FICTICIA: &str = "99990199999999000199550010000000019000000019";

#[test]
fn situacao12_glosa_somente_credito_de_chave_inexistente() -> JoinResult<()> {
    configure_the_environment();

    let tipo_operacao = coluna(Left, "tipo_operacao");
    let cst = coluna(Left, "cst");
    let natureza = coluna(Left, "natureza");
    let chave = coluna(Left, "chave");
    let valor_bc = coluna(Left, "valor_bc");
    let glosar = coluna(Middle, "glosar");

    let chaves = [
        CHAVES_DE_DOCUMENTOS_INEXISTENTES[0],
        CHAVE_EXISTENTE_FICTICIA,
        CHAVES_DE_DOCUMENTOS_INEXISTENTES[3],
    ];
    let glosas: Vec<Option<&str>> = vec![None; chaves.len()];

    let dataframe: DataFrame = df![
        tipo_operacao => [1i32, 1, 2],
        cst => [50i32, 50, 49],
        natureza => [2i32, 2, 2],
        chave => chaves.to_vec(),
        valor_bc => [100.0f64; 3],
        glosar => &glosas,
    ]?;

    let resultado: DataFrame = analisar_situacao12(dataframe.lazy())?.collect()?;

    let bases: Vec<Option<f64>> = resultado.column(valor_bc)?.f64()?.iter().collect();
    assert_eq!(bases, vec![Some(0.0), Some(100.0), Some(100.0)]);

    let mensagens: Vec<Option<&str>> = resultado.column(glosar)?.str()?.iter().collect();
    assert!(mensagens[0].is_some_and(|m| m.starts_with("Situação 12:")));
    assert!(mensagens[1].is_none());
    assert!(
        mensagens[2].is_none(),
        "CST 49 (saída) não é operação de crédito"
    );

    Ok(())
}
