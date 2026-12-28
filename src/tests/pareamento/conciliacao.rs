//! Testes didáticos da conciliação por soma e NCM (dados fictícios).
//!
//! `cargo test -- --show-output --test-threads=1 tests_conciliacao`

use super::*;

/// Itens de um lado: (valor, NCM).
type Itens = [(f64, &'static str)];

/// Exibe o documento, a soma de cada NCM e a decisão tomada.
fn conciliar(titulo: &str, efd: &Itens, nfe: &Itens) -> Vec<Grupo> {
    let valores = |itens: &Itens| itens.iter().map(|i| i.0).collect::<Vec<f64>>();
    let ncms = |itens: &Itens| {
        itens
            .iter()
            .map(|i| (!i.1.is_empty()).then(|| i.1.to_string()))
            .collect::<Vec<_>>()
    };

    println!("\n=== {titulo} ===");
    for (lado, itens) in [("EFD      ", efd), ("Documento", nfe)] {
        for (valor, ncm) in itens {
            println!("   {lado} | NCM {ncm:<10} | {valor:>9.2}");
        }
    }

    let grupos = grupos_conciliados(&valores(efd), &ncms(efd), &valores(nfe), &ncms(nfe));

    for grupo in &grupos {
        let soma: f64 = grupo.efd.iter().map(|&i| efd[i].0).sum();
        println!(
            "-> NCM {}: soma EFD = soma Doc = {soma:.2}. Conciliado (EFD {:?}, Doc {:?}).",
            grupo.ncm, grupo.efd, grupo.nfe
        );
    }
    if grupos.is_empty() {
        println!("-> Nenhum grupo conciliado: vale o pareamento por valor (Munkres).");
    }

    grupos
}

/// Índices `(efd, nfe)` de cada grupo.
fn indices(grupos: &[Grupo]) -> Vec<(Vec<usize>, Vec<usize>)> {
    grupos
        .iter()
        .map(|g| (g.efd.clone(), g.nfe.clone()))
        .collect()
}

#[test]
fn varios_itens_do_documento_aglutinados_em_uma_linha_da_efd() {
    let grupos = conciliar(
        "Aglutinação: 1 linha na EFD, 2 itens no documento",
        &[(100.0, "1111"), (50.0, "2222")],
        &[(60.0, "1111"), (50.0, "2222"), (40.0, "1111")],
    );
    assert_eq!(indices(&grupos), [(vec![0], vec![0, 2])]);
}

#[test]
fn um_item_do_documento_repartido_em_varias_linhas_da_efd() {
    let grupos = conciliar(
        "Repartição: 3 linhas na EFD, 1 item no documento",
        &[(0.10, "1111"), (0.20, "1111"), (0.40, "1111")],
        &[(0.70, "1111")],
    );
    assert_eq!(indices(&grupos), [(vec![0, 1, 2], vec![0])]);
}

#[test]
fn diferenca_de_um_centavo_nao_concilia() {
    let grupos = conciliar(
        "Um centavo de diferença",
        &[(100.01, "1111")],
        &[(60.0, "1111"), (40.0, "1111")],
    );
    assert!(grupos.is_empty());
}

#[test]
fn ncm_diferente_ou_ausente_nao_concilia() {
    let grupos = conciliar(
        "Soma igual, mas NCM diferente ou ausente",
        &[(100.0, "1111"), (30.0, "")],
        &[(60.0, "2222"), (40.0, "2222"), (10.0, ""), (20.0, "")],
    );
    assert!(grupos.is_empty());
}

#[test]
fn soma_parcial_nao_e_procurada() {
    let grupos = conciliar(
        "60 + 40 = 100, mas o documento tem mais 25 do mesmo NCM",
        &[(100.0, "1111")],
        &[(60.0, "1111"), (40.0, "1111"), (25.0, "1111")],
    );
    assert!(grupos.is_empty());
}

#[test]
fn valores_iguais_um_a_um_dispensam_conciliacao() {
    let grupos = conciliar(
        "Os mesmos valores, em outra ordem",
        &[(10.0, "1111"), (20.0, "1111")],
        &[(20.0, "1111"), (10.0, "1111")],
    );
    assert!(grupos.is_empty());
}
