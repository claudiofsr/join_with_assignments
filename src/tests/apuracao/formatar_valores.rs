use super::*;
use crate::configure_the_environment;

#[test]
/// Testa a formatação, o arredondamento e o descarte de valores desprezíveis.
fn test_formatar_valores_comportamento() -> JoinResult<()> {
    // Configura a saída do terminal para depuração em caso de falha.
    configure_the_environment();

    let aliq_pis = coluna(Left, "aliq_pis");
    let aliq_cof = coluna(Left, "aliq_cof");
    let valor_bc = coluna(Left, "valor_bc");

    // DataFrame fictício com todas as colunas exigidas:
    // valores positivos, negativos, nulos, no limite e abaixo do limite.
    let df_input = df![
        aliq_pis => [
            Some(1.65348), // arredonda para 1.6535 (mantido)
            Some(0.0001),  // exatamente no limite (mantido)
            Some(0.00003), // arredonda para 0.0000 (vira NULL)
            None,          // NULL permanece NULL
            Some(0.0)      // zero vira NULL
        ],
        aliq_cof => [
            Some(7.60),     // Standard rate (kept)
            Some(0.0001),   // exatamente no limite (mantido)
            Some(-0.00003), // arredonda para -0.0000 (vira NULL)
            Some(0.0002),   // Above threshold (kept)
            None            // NULL permanece NULL
        ],
        valor_bc => [
            Some(150.53216), // arredonda para 150.5322 (mantido)
            Some(-0.0001),   // valor absoluto no limite (mantido)
            Some(0.0),       // zero vira NULL
            Some(0.00005),   // arredonda para 0.0001 (mantido)
            None             // NULL permanece NULL
        ],
        "RBNC_Tributada" => [Some(10.0), None, None, None, None],
        "RBNC_NTributada" => [Some(20.0), None, None, None, None],
        "RBNC_Exportação" => [Some(30.0), None, None, None, None],
        "RecBrutaNCumulativa" => [Some(40.0), None, None, None, None],
        "RecBrutaCumulativa" => [Some(50.0), None, None, None, None],
        "ReceitaBrutaTotal" => [Some(60.0), None, None, None, None],
    ]?;

    println!("df_input: {df_input}");

    // Aplica formatar_valores.
    let lazyframe = df_input.lazy();
    let result_df = formatar_valores(lazyframe).collect()?;

    // Resultado esperado.
    let df_expected = df![
        aliq_pis => [
            Some(1.6535), // arredondado para cima
            Some(0.0001), // Kept
            None,         // Discarded (under threshold)
            None,         // Kept as NULL
            None          // Discarded (under threshold)
        ],
        aliq_cof => [
            Some(7.60),   // Kept
            Some(0.0001), // Kept
            None,         // Discarded (under threshold)
            Some(0.0002), // Kept
            None          // Kept as NULL
        ],
        valor_bc => [
            Some(150.5322), // arredondado para cima
            Some(-0.0001),  // mantido (valor absoluto >= limite)
            None,           // Discarded (under threshold)
            Some(0.0001),   // mantido (arredondado para 0.0001, >= limite)
            None            // Kept as NULL
        ],
        "RBNC_Tributada" => [Some(10.0), None, None, None, None],
        "RBNC_NTributada" => [Some(20.0), None, None, None, None],
        "RBNC_Exportação" => [Some(30.0), None, None, None, None],
        "RecBrutaNCumulativa" => [Some(40.0), None, None, None, None],
        "RecBrutaCumulativa" => [Some(50.0), None, None, None, None],
        "ReceitaBrutaTotal" => [Some(60.0), None, None, None, None],
    ]?;

    println!("result_df: {result_df}");

    // Schema e valores devem coincidir exatamente.
    assert_eq!(result_df, df_expected);

    Ok(())
}
