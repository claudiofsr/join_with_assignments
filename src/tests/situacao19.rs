use super::*;

const FARMA: &str = "Incidência Monofásica - Lei nº 10.147/2000, Art. 1º, Inciso I";
const PNEUS: &str = "Incidência Monofásica - Lei nº 10.485/2002, Art. 5º";

/// Linhas fictícias: (natureza, conta contábil, incidência, CNPJ Base do Destinatário).
type Linha = (i64, &'static str, Option<&'static str>, &'static str);

const LINHAS: [Linha; 6] = [
    (7, "Frete sobre vendas", Some(FARMA), "22222222"),
    (7, "Frete sobre vendas", None, "22222222"),
    (7, "Armazenagem de mercadorias", Some(FARMA), "22222222"),
    (7, "Frete sobre vendas", Some(PNEUS), "22222222"),
    (1, "Frete sobre compras", Some(FARMA), "22222222"),
    (7, "Frete entre filiais", Some(FARMA), "11111111"),
];

fn linhas_glosadas(fabricante: bool, toda_revenda: bool) -> JoinResult<Vec<bool>> {
    configure_the_environment();

    let total = LINHAS.len();
    let valor_bc = coluna(Left, "valor_bc");
    let glosar = coluna(Middle, "glosar");

    let dataframe: DataFrame = df![
        coluna(Left, "tipo_operacao") => vec![1i32; total],
        coluna(Left, "cst") => vec![50i32; total],
        coluna(Left, "natureza") => LINHAS.map(|l| l.0 as i32).to_vec(),
        coluna(Left, "item_desc") => vec![None::<&str>; total],
        coluna(Left, "contabil") => LINHAS.map(|l| l.1).to_vec(),
        coluna(Right, "origem") => vec![None::<&str>; total],
        INCIDENCIA_MONOFASICA => LINHAS.map(|l| l.2).to_vec(),
        CNPJ_BASE_DO_REMETENTE => vec!["11111111"; total],
        CNPJ_BASE_DO_DESTINATARIO => LINHAS.map(|l| l.3).to_vec(),
        valor_bc => vec![100.0f64; total],
        glosar => vec![None::<&str>; total],
    ]?;

    let resultado: DataFrame =
        glosar_frete_na_revenda(dataframe.lazy(), fabricante, toda_revenda)?.collect()?;

    let glosadas: Vec<bool> = resultado
        .column(valor_bc)?
        .f64()?
        .iter()
        .map(|base| base == Some(0.0))
        .collect();

    let mensagens = resultado.column(glosar)?.str()?;
    for (glosada, mensagem) in glosadas.iter().zip(mensagens.iter()) {
        assert_eq!(
            *glosada,
            mensagem.is_some_and(|m| m.starts_with("Situação 19:"))
        );
    }

    Ok(glosadas)
}

#[test]
fn situacao19_exige_o_produto_da_lei_10147_na_linha() -> JoinResult<()> {
    let glosadas = linhas_glosadas(false, false)?;
    assert_eq!(glosadas, vec![true, false, false, false, false, false]);
    Ok(())
}

#[test]
fn situacao19_com_premissa_do_auditor_alcanca_todo_frete_na_venda() -> JoinResult<()> {
    let glosadas = linhas_glosadas(false, true)?;
    assert_eq!(glosadas, vec![true, true, false, true, false, false]);
    Ok(())
}

#[test]
fn situacao19_nao_alcanca_o_fabricante() -> JoinResult<()> {
    let glosadas = linhas_glosadas(true, true)?;
    assert_eq!(glosadas, vec![false; LINHAS.len()]);
    Ok(())
}
