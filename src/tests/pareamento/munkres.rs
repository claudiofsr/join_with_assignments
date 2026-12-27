//! `cargo test -- --show-output tests_munkres`

use super::*;

/// Pares obtidos para `efd` e `nfe`, exibidos com os respectivos valores.
fn parear(efd: &[f64], nfe: &[f64]) -> JoinResult<Vec<(usize, usize)>> {
    let pares = munkres_assignments(efd, nfe)?;
    for &(i, j) in &pares {
        println!(
            "efd[{i}] = {:>8.2}  <->  nfe[{j}] = {:>8.2}",
            efd[i], nfe[j]
        );
    }
    Ok(pares)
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
fn valores_nao_finitos_sao_recusados() {
    for invalido in [f64::NAN, f64::INFINITY, 1e300] {
        assert!(munkres_assignments(&[1.0, invalido], &[1.0, 2.0]).is_err());
    }
}

/// Menor custo total por força bruta, com `linhas <= colunas`.
fn menor_custo(pesos: &Matrix<i64>, linha: usize, usadas: &mut [bool]) -> i64 {
    if linha == pesos.rows {
        return 0;
    }
    let mut menor = i64::MAX;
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

    for _ in 0..500 {
        let (m, n) = (1 + sortear(6), 1 + sortear(6));
        let efd: Vec<f64> = (0..m).map(|_| sortear(2000) as f64 / 100.0).collect();
        let nfe: Vec<f64> = (0..n).map(|_| sortear(2000) as f64 / 100.0).collect();

        let pares = munkres_assignments(&efd, &nfe)?;
        assert_eq!(pares.len(), efd.len().min(nfe.len()));

        let (linhas, colunas) = if m > n { (&nfe, &efd) } else { (&efd, &nfe) };
        let pesos = matriz_de_pesos(linhas, colunas)?;
        let obtido: i64 = pares
            .iter()
            .map(|&(i, j)| pesos[if m > n { (j, i) } else { (i, j) }])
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
