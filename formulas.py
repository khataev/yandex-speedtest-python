def calculate_bits_per_second(byte_count: int, duration_ms: float) -> float:
  return (byte_count * 8) / (duration_ms / 1000)
