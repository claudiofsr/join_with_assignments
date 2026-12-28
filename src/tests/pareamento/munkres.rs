//! `cargo test -- --show-output tests_munkres`

use super::*;

#[path = "exibicao.rs"]
mod exibicao;
#[path = "originais.rs"]
mod originais;
use exibicao::{Item, ItemDetalhado, parear_detalhado_e_exibir, parear_e_exibir};

/// Pareia somente por valores (sem NCM) e exibe as matrizes.
fn parear(efd: &[f64], nfe: &[f64]) -> JoinResult<Vec<(usize, usize)>> {
    let sem_ncm = |valores: &[f64]| valores.iter().map(|&v| (v, "")).collect::<Vec<Item>>();
    parear_e_exibir(&sem_ncm(efd), &sem_ncm(nfe))
}

const MENOR: [f64; 5] = [35.2, 2.34, 0.1, 22.6, 99.03];
const MAIOR: [f64; 7] = [20.01, 2.34, 5.0, 35.2, 456.04, -15.2, 47.65];

#[test]
fn munkres_assignments_example01_mais_itens_na_efd() -> JoinResult<()> {
    assert_eq!(
        parear(&MAIOR, &MENOR)?,
        [(0, 3), (1, 1), (2, 2), (3, 0), (6, 4)]
    );
    Ok(())
}

#[test]
fn munkres_assignments_example02_mais_itens_na_nfe() -> JoinResult<()> {
    assert_eq!(
        parear(&MENOR, &MAIOR)?,
        [(0, 3), (1, 1), (2, 2), (3, 0), (4, 6)]
    );
    Ok(())
}

#[test]
fn munkres_assignments_example03_listas_vazias() -> JoinResult<()> {
    assert!(parear(&[], &MAIOR)?.is_empty());
    assert!(parear(&MAIOR, &[])?.is_empty());
    Ok(())
}

#[test]
fn munkres_assignments_example04_mesma_quantidade() -> JoinResult<()> {
    let maior = [20.01, 2.34, 5.0, 35.2, 456.04];
    assert_eq!(
        parear(&MENOR, &maior)?,
        [(0, 3), (1, 1), (2, 2), (3, 0), (4, 4)]
    );
    Ok(())
}

#[test]
fn munkres_assignments_example05_dois_por_dois() -> JoinResult<()> {
    assert_eq!(parear(&[2.34, 0.1], &[2.34, 5.0])?, [(0, 0), (1, 1)]);
    Ok(())
}

#[test]
fn munkres_assignments_example06_valores_repetidos() -> JoinResult<()> {
    let efd = [
        20.01, 35.2, 2.34, 5.0, 35.2, 2.34, -15.2, 35.2, 35.2, 47.65, 2.36,
    ];
    let nfe = [35.2, 2.34, 0.1, 22.6, 99.03, 35.2, 2.35];
    let pares = parear(&efd, &nfe)?;
    assert_eq!(pares.len(), nfe.len());
    let exatos = pares.iter().filter(|&&(i, j)| efd[i] == nfe[j]).count();
    assert_eq!(exatos, 3);
    Ok(())
}

#[test]
fn valores_nao_finitos_sao_recusados() {
    for invalido in [f64::NAN, f64::INFINITY, 1e300] {
        assert!(
            munkres_assignments(&[1.0, invalido], &[1.0, 2.0], |_, _| Desempate::default())
                .is_err()
        );
    }
}

/// Itens de mesmo valor e NCM diferentes: o NCM decide o par.
#[test]
fn munkres_assignments_example07_desempate_por_ncm() -> JoinResult<()> {
    let efd = [(50.0, "2222.22.22"), (50.0, "1111.11.11")];
    let nfe = [
        (50.0, "1111.11.11"),
        (50.0, "3333.33.33"),
        (50.0, "2222.22.22"),
    ];
    assert_eq!(parear_e_exibir(&efd, &nfe)?, [(0, 2), (1, 0)]);
    Ok(())
}

/// O NCM nunca prevalece sobre o valor, nem por um centavo.
#[test]
fn munkres_assignments_example08_valor_prevalece_sobre_ncm() -> JoinResult<()> {
    let efd = [(10.00, "1111.11.11"), (20.00, "2222.22.22")];
    let nfe = [
        (10.00, "2222.22.22"),
        (10.01, "1111.11.11"),
        (20.00, "1111.11.11"),
    ];
    assert_eq!(parear_e_exibir(&efd, &nfe)?, [(0, 0), (1, 2)]);
    Ok(())
}

/// Hierarquia estrita: NCM > Descrição (`Nº do Item` não interfere).
#[test]
fn munkres_assignments_example09_hierarquia_ncm_e_descricao() -> JoinResult<()> {
    let efd = [
        ItemDetalhado {
            valor: 50.0,
            ncm: "4901.99.00",
            descricao: "LIVRO DE HISTORIA",
        },
        ItemDetalhado {
            valor: 50.0,
            ncm: "4901.99.00",
            descricao: "CADERNO",
        },
        ItemDetalhado {
            valor: 50.0,
            ncm: "9403.60.00",
            descricao: "MESA",
        },
    ];
    let nfe = [
        ItemDetalhado {
            valor: 50.0,
            ncm: "9403.60.00",
            descricao: "MESA DE MADEIRA",
        },
        ItemDetalhado {
            valor: 50.0,
            ncm: "4901.99.00",
            descricao: "CADERNO",
        },
        ItemDetalhado {
            valor: 50.0,
            ncm: "4901.99.00",
            descricao: "LIVRO DE HISTORIA",
        },
    ];
    assert_eq!(
        parear_detalhado_e_exibir(&efd, &nfe)?,
        [(0, 2), (1, 1), (2, 0)]
    );
    Ok(())
}

/// Menor custo total por força bruta, com `linhas <= colunas`.
fn menor_custo(pesos: &Matrix<i128>, linha: usize, usadas: &mut [bool]) -> i128 {
    if linha == pesos.rows {
        return 0;
    }
    let mut menor = i128::MAX;
    for coluna in 0..pesos.columns {
        if !usadas[coluna] {
            usadas[coluna] = true;
            let custo = pesos[(linha, coluna)] + menor_custo(pesos, linha + 1, usadas);
            menor = menor.min(custo);
            usadas[coluna] = false;
        }
    }
    menor
}

#[test]
fn atribuicao_tem_custo_minimo_em_casos_pseudoaleatorios() -> JoinResult<()> {
    let mut semente: u64 = 7;
    let mut sortear = |limite: u64| {
        semente = semente.wrapping_mul(6364136223846793005).wrapping_add(1);
        (semente >> 33) % limite
    };

    for caso in 0..1000 {
        let limite = if caso % 2 == 0 { 2000 } else { 4 };
        let (m, n) = (1 + sortear(6), 1 + sortear(6));
        let efd: Vec<f64> = (0..m).map(|_| sortear(limite) as f64 / 100.0).collect();
        let nfe: Vec<f64> = (0..n).map(|_| sortear(limite) as f64 / 100.0).collect();
        let ncm_efd: Vec<u64> = (0..m).map(|_| sortear(3)).collect();
        let ncm_nfe: Vec<u64> = (0..n).map(|_| sortear(3)).collect();
        let desc_efd: Vec<u64> = (0..m).map(|_| sortear(3)).collect();
        let desc_nfe: Vec<u64> = (0..n).map(|_| sortear(3)).collect();

        let criterio = |i: usize, j: usize| Desempate {
            mesmo_ncm: ncm_efd[i] == ncm_nfe[j],
            mesma_descricao: desc_efd[i] == desc_nfe[j],
        };

        let pares = munkres_assignments(&efd, &nfe, criterio)?;
        assert_eq!(pares.len(), efd.len().min(nfe.len()));

        let pesos = matriz_de_pesos(&efd, &nfe, criterio)?;
        let obtido: i128 = pares
            .iter()
            .map(|&(i, j)| pesos[posicao(&efd, &nfe, i, j)])
            .sum();

        let mut usadas = vec![false; pesos.columns];
        assert_eq!(
            obtido,
            menor_custo(&pesos, 0, &mut usadas),
            "{efd:?} {nfe:?}"
        );
    }
    Ok(())
}

#[test]
fn empate_em_intervalos_disjuntos_favorece_menor_distancia() -> JoinResult<()> {
    // [0, 1] x [2, 100]: custo linear empata em 101, mas isqrt favorece 1 <-> 2.
    assert_eq!(
        munkres_assignments(&[0.0, 1.0], &[2.0, 100.0], |_, _| Desempate::default())?,
        [(0, 1), (1, 0)]
    );
    Ok(())
}

#[test]
fn precisao_em_centavos_com_folga_extrema_e_prefixacao_larga() -> JoinResult<()> {
    // Folga de R$ 100 milhões não distorce comparação de R$ 0,01.
    let efd = [10.00, 10.01, 100_000_000.00];
    let nfe = [10.01, 10.00, 100_000_000.00];
    assert_eq!(
        munkres_assignments(&efd, &nfe, |_, _| Desempate::default())?,
        [(0, 1), (1, 0), (2, 2)]
    );

    // 500 pares únicos exatos resolvidos instantaneamente por pré-fixação + 2 residuais.
    let mut grande_efd: Vec<f64> = (1..=500).map(|i| i as f64 * 10.0).collect();
    let mut grande_nfe: Vec<f64> = (1..=500).rev().map(|i| i as f64 * 10.0).collect();
    grande_efd.extend([5.00, 5.00]);
    grande_nfe.extend([5.00, 5.00]);
    let pares = munkres_assignments(&grande_efd, &grande_nfe, |_, _| Desempate::default())?;
    assert_eq!(pares.len(), 502);
    assert_eq!(pares[0], (0, 499));
    Ok(())
}
