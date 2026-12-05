def calculate_bits_per_second(byte_count: int, duration_s: float) -> float:
    return (byte_count * 8) / (duration_s)
