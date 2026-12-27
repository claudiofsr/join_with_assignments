//! Enquadramentos que dependem da descrição do item (dados fictícios).
//!
//! `cargo test -- --show-output tests_enquadramento`

use super::{
    legislacao_aliquota_zero::base_legal_de_aliquota_zero as aliquota_zero,
    legislacao_incidencia_monofasica::base_legal_de_incidencia_monofasica as monofasica,
};

/// Confere, para cada item, se há Alíquota Zero e/ou Incidência Monofásica.
fn conferir(casos: &[(u64, &str, bool, bool)]) {
    for &(ncm, descricao, zero, mono) in casos {
        let obtido = (aliquota_zero(ncm, descricao), monofasica(ncm, descricao));
        println!(
            "NCM {ncm:>8} | {descricao}\n    zero: {:?}\n    mono: {:?}",
            obtido.0, obtido.1
        );
        assert_eq!(
            (obtido.0.is_some(), obtido.1.is_some()),
            (zero, mono),
            "NCM {ncm} ({descricao})"
        );
    }
}

#[test]
fn vacina_veterinaria_tem_aliquota_zero_e_nao_e_monofasica() {
    conferir(&[
        (30024210, "Vacina contra febre aftosa", true, false),
        (30024290, "Vacina para aves", true, false),
        (30024115, "Vacina de uso humano", false, true),
    ]);
}

#[test]
fn codigo_3002_90_99_depende_de_ser_inoculante() {
    conferir(&[
        (30029099, "Inoculante para soja", true, false),
        (30029099, "Outro produto biologico", false, true),
    ]);
}

#[test]
fn sabao_de_toucador_e_o_ex_01() {
    conferir(&[
        (34011190, "Sabonete em barra 90g", true, false),
        (34011190, "Produto de toucador Ex 01", true, false),
        (34011190, "Lenco impregnado de detergente", false, true),
    ]);
}

#[test]
fn bebidas_lacteas_nao_sao_bebidas_frias() {
    conferir(&[
        (22029900, "Bebida lactea sabor morango", true, false),
        (22029900, "Achocolatado pronto", true, false),
        (22021000, "Refrigerante de cola", false, true),
    ]);
}

#[test]
fn codigo_2208_90_00_so_alcanca_alcool() {
    conferir(&[
        (22089000, "Alcool etilico hidratado", false, true),
        (22089000, "Aguardente composta", false, false),
    ]);
}

#[test]
fn ex_01_de_preparacoes_compostas_nao_confunde_ex_10() {
    conferir(&[
        (21069010, "Concentrado Ex 01", true, false),
        (21069010, "Concentrado Ex 10", false, false),
    ]);
}

#[test]
fn enquadramentos_que_exigem_descricao() {
    // (NCM, descrição, Alíquota Zero, Monofásica): a segunda linha de cada par tem só o NCM.
    conferir(&[
        (38089329, "Herbicida glifosato 20L", true, false),
        (38089419, "Desinfetante de uso domestico", false, false),
        (31051000, "Fertilizante NPK", true, false),
        (31051000, "Suplemento de uso veterinario", false, false),
        (19059090, "Pao frances", true, false),
        (19059090, "Biscoito", false, false),
        (2109900, "Carne de frango salgada", true, false),
        (2109900, "Carne salgada", false, false),
        (2068000, "Miudos de cordeiro", true, false),
        (2068000, "Miudos bovinos", false, false),
        (5111000, "Semen bovino", true, false),
        (5111000, "Residuo de sementes", false, false),
    ]);
}

#[test]
fn autopecas_com_ex_ou_destinacao_exigem_descricao() {
    conferir(&[
        (73201000, "Mola de folhas para caminhao", false, true),
        (73201000, "Mola industrial", false, false),
        (40169990, "Peca de borracha Ex 03", false, true),
        (40169990, "Tapete de borracha", false, false),
        (85011019, "Motor de vidro eletrico", false, true),
        (85011019, "Micromotor de brinquedo", false, false),
    ]);
}

#[test]
fn bebidas_dos_codigos_residuais_exigem_descricao() {
    conferir(&[
        (22029900, "Bebida energetica", false, true),
        (22029900, "Bebida de soja", false, false),
        (22019000, "Agua em galao", false, true),
        (22019000, "Gelo em cubos", false, false),
        (22021000, "Guarana 2L", false, true),
    ]);
}

#[test]
fn embarcacoes_nao_tem_aliquota_zero_e_ortopedicos_tem() {
    conferir(&[
        (89012000, "Navio cargueiro", false, false),
        (89039900, "Barco de recreio", false, false),
        (90211010, "Artigo ortopedico", true, false),
        (90213110, "Protese articular", true, false),
    ]);
}

#[test]
fn gas_natural_liquefeito_nao_e_glp() {
    conferir(&[
        (27111910, "GLP a granel", false, true),
        (27111100, "Gas natural liquefeito", false, false),
    ]);
}

#[test]
fn agua_mineral_natural_tem_aliquota_zero_e_nao_e_bebida_fria() {
    conferir(&[
        (22011000, "Agua mineral sem gas 500ml", true, false),
        (22011000, "AGUA MIN. 20L", true, false),
        (22011000, "Agua mineralizada artificialmente", false, true),
        (22011000, "Agua mineral artificial", false, true),
        (22011000, "Agua gaseificada", false, true),
    ]);
}

#[test]
fn livros_projetores_e_antiescaras() {
    conferir(&[
        (49019900, "Livro didatico", true, false),
        (49019900, "Folheto promocional", false, false),
        (90072090, "Projetor de cinema", true, false),
        (90079200, "Lente para projetor", true, false),
        (90079100, "Peca de camera", false, false),
        (94049000, "Almofada antiescara", true, false),
        (94049000, "Almofada decorativa", false, false),
    ]);
}

#[test]
fn equipamentos_assistivos_do_art_28_exigem_o_que_a_lei_descreve() {
    // Cada par: o mesmo NCM com e sem a qualificação exigida pelo texto legal.
    conferir(&[
        (84716052, "Teclado adaptado", true, false),
        (84716052, "Teclado USB comum", false, false),
        (84716090, "Linha braille 40 celulas", true, false),
        (84716090, "Leitor de cartoes", false, false),
        (84701000, "Calculadora com sintetizador de voz", true, false),
        (84701000, "Calculadora de mesa", false, false),
        (90219019, "Neuroestimulador implantavel", true, false),
        (90219019, "Implante generico", false, false),
        (90219082, "", true, false),
    ]);
}
