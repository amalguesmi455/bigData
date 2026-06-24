package ma.bigdata.sales;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class SalesTotalByCity {
    public static void main(String[] args) throws Exception {
        // Arguments:
        // 1) input HDFS
        // 2) output HDFS
        // 3) groupement optionnel: ville, produit ou ville-produit
        // 4) mesure optionnelle: ca ou quantite
        if (args.length < 2 || args.length > 4) {
            System.err.println("Usage: SalesTotalByCity <input> <output> [ville|produit|ville-produit] [ca|quantite]");
            System.exit(2);
        }

        // Valeurs par defaut: chiffre d'affaires par ville.
        String groupBy = args.length >= 3 ? args[2].trim().toLowerCase() : "ville";
        String metric = args.length == 4 ? args[3].trim().toLowerCase() : "ca";

        if (!"ville".equals(groupBy) && !"produit".equals(groupBy) && !"ville-produit".equals(groupBy)) {
            System.err.println("Le groupement doit etre 'ville', 'produit' ou 'ville-produit'.");
            System.exit(2);
        }

        if (!"ca".equals(metric) && !"quantite".equals(metric)) {
            System.err.println("La mesure doit etre 'ca' ou 'quantite'.");
            System.exit(2);
        }

        Configuration configuration = new Configuration();
        // Envoyer les choix au Mapper.
        configuration.set("sales.group.by", groupBy);
        configuration.set("sales.metric", metric);

        Job job = Job.getInstance(configuration, "sales " + metric + " by " + groupBy);

        // Configuration des classes MapReduce.
        job.setJarByClass(SalesTotalByCity.class);
        job.setMapperClass(SalesMapper.class);
        job.setCombinerClass(SalesReducer.class);
        job.setReducerClass(SalesReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        // Chemins HDFS d'entree et de sortie.
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
