package ma.bigdata.sales;

import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class SalesReducer extends Reducer<Text, DoubleWritable, Text, DoubleWritable> {
    private final DoubleWritable totalValue = new DoubleWritable();

    @Override
    protected void reduce(Text key, Iterable<DoubleWritable> values, Context context)
            throws IOException, InterruptedException {
        double total = 0.0;

        // Additionner toutes les valeurs qui ont la meme cle.
        // Exemple: toutes les ventes de Tunis ou toutes les ventes de Souris.
        for (DoubleWritable value : values) {
            total += value.get();
        }

        // Ecrire le resultat final: cle -> total.
        totalValue.set(total);
        context.write(key, totalValue);
    }
}
