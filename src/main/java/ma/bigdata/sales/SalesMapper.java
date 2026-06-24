package ma.bigdata.sales;

import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class SalesMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
    private final Text groupKey = new Text();
    private final DoubleWritable resultValue = new DoubleWritable();
    private String groupBy;
    private String metric;

    @Override
    protected void setup(Context context) {
        // Ces parametres sont envoyes par la classe principale.
        // Exemple: groupBy=produit et metric=ca pour calculer le CA par produit.
        groupBy = context.getConfiguration().get("sales.group.by", "ville");
        metric = context.getConfiguration().get("sales.metric", "ca");
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();

        // Ignorer la ligne vide et l'entete du fichier CSV.
        if (line.isEmpty() || line.startsWith("date;")) {
            return;
        }

        // Format attendu: date;ville;produit;quantite;prix_unitaire.
        String[] columns = line.split(";");
        if (columns.length != 5) {
            return;
        }

        String city = columns[1].trim();
        String product = columns[2].trim();
        int quantity = Integer.parseInt(columns[3].trim());
        double unitPrice = Double.parseDouble(columns[4].trim());

        // Choisir la cle MapReduce selon l'analyse demandee.
        if ("produit".equalsIgnoreCase(groupBy)) {
            groupKey.set(product);
        } else if ("ville-produit".equalsIgnoreCase(groupBy)) {
            groupKey.set(city + ";" + product);
        } else {
            groupKey.set(city);
        }

        // Choisir la valeur a additionner: quantite ou chiffre d'affaires.
        if ("quantite".equalsIgnoreCase(metric)) {
            resultValue.set(quantity);
        } else {
            resultValue.set(quantity * unitPrice);
        }

        context.write(groupKey, resultValue);
    }
}
