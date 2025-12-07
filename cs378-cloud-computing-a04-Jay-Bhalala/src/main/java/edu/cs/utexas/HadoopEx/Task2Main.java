package edu.cs.utexas.HadoopEx;

public class Task2Main {
  public static void main(String[] args) throws Exception {
    // forward: task2 <input> <scratch_dir> [lr] [iters]
    TaxiGD.main(prepend("task2", args));
  }
  private static String[] prepend(String first, String[] rest) {
    String[] out = new String[rest.length + 1];
    out[0] = first; System.arraycopy(rest, 0, out, 1, rest.length); return out;
  }
}
