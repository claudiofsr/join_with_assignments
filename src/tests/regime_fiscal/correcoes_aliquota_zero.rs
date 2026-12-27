use super::*;

#[test]
fn pas_eolicas_sao_excluidas_do_ex_01_do_aerogerador() {
    // Lei nº 10.865/2004, art. 28, XXXVII: "exceto pás eólicas".
    assert_eq!(
        base_legal_de_aliquota_zero(85030090, "Pá eólica de aerogerador"),
        None
    );
    assert_eq!(
        base_legal_de_aliquota_zero(85030090, "PAS EOLICAS 80M"),
        None
    );
}

#[test]
fn partes_de_aerogerador_exceto_pas_tem_aliquota_zero() {
    for descricao in ["Nacele de aerogerador", "Cubo (Hub) do gerador eólico"] {
        let base = base_legal_de_aliquota_zero(85030090, descricao);
        assert!(
            base.is_some_and(|b| b.contains("XXXVII")),
            "{descricao}: {base:?}"
        );
    }
}

#[test]
fn aeronaves_posicao_88_02_e_codigo_8806_10() {
    assert!(base_legal_de_aliquota_zero(88021100, "").is_some());
    assert!(base_legal_de_aliquota_zero(88061000, "").is_some());
    assert_eq!(base_legal_de_aliquota_zero(88069100, ""), None);
}

#[test]
fn peixes_somente_0302_91_e_excetuado() {
    // Art. 605, XX, "a", da IN RFB nº 2.121/2022: "03.02, exceto 0302.91.00".
    assert_eq!(base_legal_de_aliquota_zero(3029100, ""), None);
    assert!(base_legal_de_aliquota_zero(3029200, "").is_some());
    assert!(base_legal_de_aliquota_zero(3029900, "").is_some());
}

#[test]
fn inoculantes_nos_codigos_do_art_605_vi() {
    for ncm in [30024999, 30025900, 30029000, 30029099] {
        let base = base_legal_de_aliquota_zero(ncm, "Inoculante para soja");
        assert!(base.is_some(), "NCM {ncm}");
    }
}

#[test]
fn acessibilidade_conforme_art_76_da_in_2121() {
    assert!(base_legal_de_aliquota_zero(90219013, "").is_some());
    assert!(base_legal_de_aliquota_zero(84729099, "Máquina de escrever em Braille").is_some());
    assert!(base_legal_de_aliquota_zero(85258919, "Lupa eletrônica").is_some());
    assert_eq!(base_legal_de_aliquota_zero(84729099, "Grampeador"), None);
    assert_eq!(base_legal_de_aliquota_zero(85258919, "Webcam"), None);
}

#[test]
fn pintos_de_um_dia_somente_posicao_0105_11() {
    assert!(base_legal_de_aliquota_zero(1051100, "").is_some());
    assert!(base_legal_de_aliquota_zero(1051199, "").is_some());
    assert_eq!(base_legal_de_aliquota_zero(10511, ""), None);
}
