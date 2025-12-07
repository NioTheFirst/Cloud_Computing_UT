package edu.cs.utexas.HadoopEx;

public class Task3Main {
  public static void main(String[] args) throws Exception {
    // forward: task3 <input> <scratch_dir> [lr] [iters]
    TaxiGD.main(prepend("task3", args));
  }
  private static String[] prepend(String first, String[] rest) {
    String[] out = new String[rest.length + 1];
    out[0] = first; System.arraycopy(rest, 0, out, 1, rest.length); return out;
  }
}
