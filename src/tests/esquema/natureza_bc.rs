use super::*;

#[test]
/// Desconto, ressarcimento e contribuição a recolher têm rótulos distintos (PIS/PASEP e COFINS).
fn rotulos_do_saldo_de_credito_com_desconto_ou_ressarcimento() -> PolarsResult<()> {
    let esperado = [
        "Saldo de Crédito Passível de Desconto (PIS/PASEP)",
        "Contribuição a Recolher (PIS/PASEP)",
        "Saldo de Crédito Passível de Ressarcimento (PIS/PASEP)",
        "Saldo de Crédito Passível de Desconto ou Ressarcimento (PIS/PASEP)",
        "Saldo de Crédito Passível de Desconto (COFINS)",
        "Contribuição a Recolher (COFINS)",
        "Saldo de Crédito Passível de Ressarcimento (COFINS)",
        "Saldo de Crédito Passível de Desconto ou Ressarcimento (COFINS)",
        "999: Valor Inválido!",
    ];
    let codigos = Column::new(
        "natureza".into(),
        [301i64, 302, 303, 304, 305, 306, 307, 308, 999],
    );
    let coluna = descricao_da_natureza_da_bc_dos_creditos(codigos)?;
    let obtido: Vec<Option<&str>> = coluna.str()?.iter().collect();

    assert_eq!(obtido, esperado.map(Some));

    Ok(())
}
