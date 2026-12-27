use super::*; // Importa a trait e sua implementação.

#[test]
fn test_max_f64_standard() {
    let vector: Vec<f64> = vec![4.2, -3.7, 8.1, 0.9, -2.8, 0.0, -0.0];
    let max = vector.iter().cloned().float_max();
    println!("Max Value for vector: {:?}", max);
    assert!(
        max == 8.1,
        "Expected 8.1 Max Value for vector, got {:?}",
        max
    );
}

#[test]
fn test_min_f64_standard() {
    let vector: Vec<f64> = vec![4.2, -3.7, 8.1, 0.9, -2.8, 0.0, -0.0];
    let min = vector.iter().cloned().float_min();
    println!("Min Value for vector: {:?}", min);
    assert!(
        min == -3.7,
        "Expected -3.7 Min Value for vector, got {:?}",
        min
    );
}

#[test]
fn test_max_f64_with_nan_ignored() {
    let nan_vector: Vec<f64> = vec![1.0, f64::NAN, 3.0];
    let max_val = nan_vector.iter().cloned().float_max();
    println!("Value for nan_vector (max, NaN ignored): {:?}", max_val);
    // 3.0, pois f64::max ignora NaN se houver outro valor
    assert_eq!(
        max_val, 3.0,
        "Expected 3.0 when NaN is present, got {:?}",
        max_val
    );
}

#[test]
fn test_min_f64_with_nan_ignored() {
    let nan_vector: Vec<f64> = vec![1.0, f64::NAN, 3.0];
    let min_val = nan_vector.iter().cloned().float_min();
    println!("Value for nan_vector (min, NaN ignored): {:?}", min_val);
    // 1.0, pois f64::min ignora NaN se houver outro valor
    assert_eq!(
        min_val, 1.0,
        "Expected 1.0 when NaN is present, got {:?}",
        min_val
    );
}

#[test]
fn test_empty_vector_returns_nan() {
    let empty_vector: Vec<f64> = vec![];

    let max_val = empty_vector.iter().cloned().float_max();
    println!("Value for empty_vector (max): {:?}", max_val);
    assert!(
        max_val.is_nan(),
        "Expected NaN for empty vector, got {:?}",
        max_val
    );

    let min_val = empty_vector.iter().cloned().float_min();
    println!("Value for empty_vector (min): {:?}", min_val);
    assert!(
        min_val.is_nan(),
        "Expected NaN for empty vector, got {:?}",
        min_val
    );
}

#[test]
fn test_all_nan_vector_returns_nan() {
    let all_nan_vector: Vec<f64> = vec![f64::NAN, f64::NAN];

    let max_val = all_nan_vector.iter().cloned().float_max();
    println!("Value for all_nan_vector (max): {:?}", max_val);
    // Só há NaN, inclusive o acumulador inicial: o resultado é NaN.
    assert!(
        max_val.is_nan(),
        "Expected NaN for all-NaN vector, got {:?}",
        max_val
    );

    let min_val = all_nan_vector.iter().cloned().float_min();
    println!("Value for all_nan_vector (min): {:?}", min_val);
    assert!(
        min_val.is_nan(),
        "Expected NaN for all-NaN vector, got {:?}",
        min_val
    );
}
