package .spark

import java.sql.Date

import com.beust.jcommander.{JCommander, MissingCommandException}

import com.socgen.iot.spark.utils.SparkUtils.{getSDCReferential, mdpUDF, withAddCurrenDate}
import org.apache.log4j.{LogManager, Logger}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
  * @author X176616 (bailo.bah-ext@socgen.com)
  * @version 1.0
  * @since 29/10/2018 
  *        Societe Generale Technology Solutions
  */
object Main extends SparkIotContext {

  private lazy val LOG: Logger = LogManager.getLogger(Main.getClass)



  var TcoDF : DataFrame = _
  var TcbDF : DataFrame = _
  var RefEsDF : DataFrame = _
  val DB_BASE = s"$DB_DIR/$DB_NAME.db"

  def main(args: Array[String]) {


    import ss.implicits._

    //val ( tcojLocation,tcbLocation, refEsLocation,dt )= parseArgs(args)
    val ( tcojLocation,tcbLocation, refEsLocation,dt )= evaluate_options(args)

    LOG.info(s"KAKONI LOG: $tcojLocation, $tcbLocation, $refEsLocation,$dt : db : $DB_BASE")

    val job = new SimpleIotJob(ss)

    /**
      * Load TCOJ file into table
      */

    try{
      TcoDF = job.loadTcoj(tcojLocation, dt).cache()
      job.flushToHive(TcoDF, s"$DB_NAME.$TCOJ_TABBLE")

      LOG.info(s"Successfully load tcoj file into $DB_NAME.$TCOJ_TABBLE ")

    }catch{
      case e : Exception =>{
        LOG.error(s" Could not load data from tcoj in $DB_NAME.$TCOJ_TABBLE [ ${e.getMessage} ]")
      }
    }

    /**
      * Load TCB file into table
      */

    try{
      TcbDF = job.loadTransCb(tcbLocation, dt)
      job.flushToHive(TcbDF, s"$DB_NAME.$TCB_TABLE")

      LOG.info(s"Successfully load tcb file into $DB_NAME.$TCB_TABLE")

    }catch{
      case e : Exception =>{
        LOG.error(s" Could not load data in $DB_NAME.$TCB_TABLE [  ${e.getMessage} ]")
      }
    }

    /**
      * Load RefEs file into table
      */
    try{

      RefEsDF = job.loadRefEs(refEsLocation, dt)
      job.flushToHive(RefEsDF, s"$DB_NAME.$REF_ES_TABLE")

      LOG.info(s"Successfully load refes file into $DB_NAME.$REF_ES_TABLE")
    }catch{
      case e : Exception =>{
        LOG.error(s"Could not load data in $DB_NAME.$REF_ES_TABLE  [ ${e.getMessage}  ]")
      }
    }

    //try create table mdp
    val refRglFileName = s"$DB_BASE/$REF_RGL_CAT_TABLE"


    val DS_REF = job.loadReferential(refRglFileName)
    DS_REF.cache()

    /**
      * MDP
      */
    try {
      val mdpReferential: Array[RefRglSDC] = getSDCReferential(ss,DS_REF, ";MDP;")
      val bRef = context.broadcast(mdpReferential)

      val MDP_DF = TcoDF.select(MDP_COLUMNS_NAMES.dropRight(1).map(name=> col(name)):_*)
        .withColumn("axemdp", mdpUDF(bRef)($"signe",$"cdopcz",$"lib_ope",$"qualif_lib_ope"))
        .select(MDP_COLUMNS_NAMES.head, MDP_COLUMNS_NAMES.tail:_*)
        .transform(withAddCurrenDate(Date.valueOf(dt)))
      job.flushToHive(MDP_DF, s"$DB_NAME.$MDP_TABLE_TMP")
      LOG.info(s"Successfully load data into $DB_NAME.$MDP_TABLE_TMP")

    }catch{
      case e : Exception =>{
        LOG.error(s"Could not load data in $DB_NAME.$MDP_TABLE_TMP [ ${e.getMessage}  ]")
      }
    }

    /**
      * OBJ
      */
    val redGdbFileName = $"$DB_BASE/$REF_GDB_TABLE"

    DS_REF.unpersist()

    //stop spark
    shutdown()

  }


//  def parseArgs(args: Array[String]): (String, String, String, String) = {
//    val jCommander = JCommander.newBuilder().programName(this.getClass.getSimpleName).addObject(CommandLineArgs).build()
//    try{
//      jCommander.parse(args:_*)
//
//    }catch {
//      case mce: MissingCommandException =>
//        LOG.warn(mce.getMessage)
//        LOG.info("KAKONI : " + jCommander.getCommands)
//        LOG.info("KAKONI : " + jCommander.getMainParameterValue)
//        jCommander.usage()
//
//      case e : Exception => {
//        //
//        //        e.printStackTrace
//        //        usage()
//        LOG.error(s"Could not parse arguments, message: ${e.getMessage()} ")
//        LOG.error("KAKONI : :)")
//        LOG.info("KAKONI : " + jCommander.getCommands)
//        LOG.info("KAKONI : " + jCommander.getMainParameterValue)
//        System.exit(EXIT_UN)
//      }
//
//    }
//
//    if (CommandLineArgs.help) {
//      jCommander.usage()
//      System.exit(EXIT_ZERO)
//    }
//    (CommandLineArgs.inputTcojPath, CommandLineArgs.inputTcbPath, CommandLineArgs.inputRefEsPath, CommandLineArgs.dt)
//
//  }

}

package spark.utils

import com.beust.jcommander.{JCommander, Parameter}
import com.socgen.iot.spark.Constants._
import org.apache.commons.cli._
import org.apache.log4j.{LogManager, Logger}
/**
  * @author X176616 (bailo.bah-ext@socgen.com)
  * @version 1.0
  * @since 29/10/2018 
  *        Societe Generale Technology Solutions
  */
object CommandLineArgs {

  private lazy val LOG: Logger = LogManager.getLogger(CommandLineArgs.getClass)
  @Parameter(
    names = Array("-tcoj", "--inputTcojPath"),
    description = "Hdfs input tcoj path",
    required = true, order = 0)
  var inputTcojPath: String = _

  @Parameter(
    names = Array("-tcb", "--inputTcbPath"),
    description = "Hdfs input tcb path",
    required = true, order = 1)
  var inputTcbPath: String = _

  @Parameter(
    names = Array("-es", "--inputRefEsPath"),
    description = "Hdfs input refes path",
    required = true, order = 2)
  var inputRefEsPath: String = _
  @Parameter(
    names = Array("-d", "--dt"),
    description = "Processs Date",
    required = true, order = 3)
  var dt: String = _

  @Parameter(
    names = Array("-h", "--help"), help = true)
  var help = false



  val options = new Options()

  /**
    * Evaluates the command line arguments and generates errors as necessary
    * The implementation uses the Apache CLI library that also fetchData uses
    *
    * args: the array of command line arguments
    */
  def evaluate_options(commandLineArguments : Array[String]) : (String, String, String, String) = {


    val tcoj_option = new Option( "inputTcojPath", true, "Hdfs input tcoj path")
    tcoj_option.setRequired(true)
    options.addOption(tcoj_option)

    val transcb_option = new Option("inputTcbPath", true, "Hdfs input tcb path")
    transcb_option.setRequired(true)
    options.addOption(transcb_option)

    val refes_option = new Option("inputRefEsPath", true, "Hdfs input refes path")
    refes_option.setRequired(true)
    options.addOption(refes_option)
    val dt_option = new Option("dt", true, "Processs Date")
    dt_option.setRequired(true)
    options.addOption(dt_option)

    val help_option = new Option("h", "help", false, "Help message")
    help_option.setRequired(false)
    options.addOption(help_option)

    val parser = new DefaultParser()

    var commandLine: CommandLine = null
    try{
      commandLine = parser.parse( options, commandLineArguments)
      logger.info("KAKONI Args : "+commandLine.getArgList())
    }catch {
      case moe: org.apache.commons.cli.MissingOptionException => {
        usage()
        LOG.error(s"getMissingOptions: [${moe.getMessage} ] " +moe.getMissingOptions)
        System.exit(EXIT_UN)
      } case e : Exception => {

        e.printStackTrace
        usage()
        LOG.error(s"Could not parse arguments, message: ${e.getMessage()} ")
        System.exit(EXIT_UN)
      }

    }

    // Si mode aide

    if (commandLine.hasOption("hnano elp")) {
      val formatter = new HelpFormatter
      formatter.printHelp("IOT", options, true)
      System.exit(EXIT_ZERO)
    }
    val tcoj = commandLine.getOptionValue("inputTcojPath")
    val tcb = commandLine.getOptionValue("inputTcbPath")
    val refes = commandLine.getOptionValue("inputRefEsPath")
    val dt = commandLine.getOptionValue("dt")
    (tcoj, tcb, refes,dt)

  }

  def usage() {
    val formatter = new HelpFormatter()
    formatter.printHelp( "IOT", options, true)
    LOG.error("Missing option")
  }
}



pom

<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.socgen.iot.spark</groupId>
    <artifactId>iot_spark2</artifactId>
    <version>4.0.0</version>

    <properties>

        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <!--Maven -->
        <maven.scala.plugin.version>2.15.2</maven.scala.plugin.version>
        <maven.assembly.plugin>2.2-beta-2</maven.assembly.plugin>
        <!--Spark -->
        <spark.version>2.2.1</spark.version>
        <!--Scala -->
        <scala.version>2.11.8</scala.version>
        <scala.binary.version>2.11</scala.binary.version>
        <!--Tests  -->
        <scalatest.version>3.0.3</scalatest.version>
        <junit.version>4.12</junit.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.scala-lang</groupId>
            <artifactId>scala-library</artifactId>
            <version>${scala.version}</version>
            <scope>provided</scope>
        </dependency>
        <dependency>
            <groupId>org.apache.spark</groupId>
            <artifactId>spark-core_${scala.binary.version}</artifactId>
            <version>${spark.version}</version>
            <scope>provided</scope>
        </dependency>
        <dependency>
            <groupId>org.apache.spark</groupId>
            <artifactId>spark-sql_${scala.binary.version}</artifactId>
            <version>${spark.version}</version>
            <scope>provided</scope>
        </dependency>
        <dependency>
            <groupId>org.apache.spark</groupId>
            <artifactId>spark-hive_${scala.binary.version}</artifactId>
            <version>${spark.version}</version>
            <scope>provided</scope>
        </dependency>
        <!-- https://mvnrepository.com/artifact/com.beust/jcommander -->
        <dependency>
            <groupId>com.beust</groupId>
            <artifactId>jcommander</artifactId>
            <version>1.72</version>
            <scope>compile</scope>
        </dependency>
        <!-- https://mvnrepository.com/artifact/commons-cli/commons-cli -->
        <dependency>
            <groupId>commons-cli</groupId>
            <artifactId>commons-cli</artifactId>
            <version>1.4</version>
        </dependency>
        <!-- https://mvnrepository.com/artifact/com.github.scopt/scopt -->
        <dependency>
            <groupId>com.github.scopt</groupId>
            <artifactId>scopt_2.11</artifactId>
            <version>3.5.0</version>
            <scope>compile</scope>
        </dependency>

        <!-- https://mvnrepository.com/artifact/com.typesafe/config -->
        <dependency>
            <groupId>com.typesafe</groupId>
            <artifactId>config</artifactId>
            <version>1.3.3</version>
        </dependency>

        <!-- https://mvnrepository.com/artifact/com.github.mrpowers/spark-fast-tests -->
        <dependency>
            <groupId>org.scalatest</groupId>
            <artifactId>scalatest_${scala.binary.version}</artifactId>
            <version>${scalatest.version}</version>
            <scope>test</scope>
        </dependency>
        <!-- https://mvnrepository.com/artifact/MrPowers/spark-fast-tests -->
        <dependency>
            <groupId>com.holdenkarau</groupId>
            <artifactId>spark-testing-base_2.11</artifactId>
            <version>${spark.version}_0.10.0</version>
            <scope>test</scope>
        </dependency>

    </dependencies>

    <build>
        <finalName>${project.artifactId}</finalName>
        <sourceDirectory>src/main/scala</sourceDirectory>
        <testSourceDirectory>src/test/scala</testSourceDirectory>

        <resources>
            <resource>
                <directory>src/main/resources</directory>
                <filtering>true</filtering>

            </resource>

        </resources>

        <plugins>
            <plugin>
                <groupId>net.alchim31.maven</groupId>
                <artifactId>scala-maven-plugin</artifactId>
                <version>3.2.2</version>
                <executions>
                    <execution>
                        <phase>process-sources</phase>
                        <goals>
                            <goal>compile</goal>
                            <goal>testCompile</goal>
                        </goals>
                        <configuration>
                            <scalaCompatVersion>${scala.binary.version}</scalaCompatVersion>
                            <scalaVersion>${scala.version}</scalaVersion>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-assembly-plugin</artifactId>

                <executions>
                    <execution>
                        <id>bin-${env}</id>
                        <phase>install</phase>
                        <goals>
                            <goal>single</goal>
                        </goals>
                        <configuration>
                            <descriptorRefs>
                                <descriptorRef>jar-with-dependencies</descriptorRef>
                            </descriptorRefs>
                            <filters>
                                <filter>src/main/resources/${env}.properties</filter>
                            </filters>
                            <finalName>${project.artifactId}-${project.version}-${env}</finalName>
                            <descriptors>
                                <descriptor>src/main/resources/bin.xml</descriptor>
                            </descriptors>
                        </configuration>
                    </execution>

                </executions>
            </plugin>
            <!-- disable surefire -->
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-surefire-plugin</artifactId>
                <version>2.18.1</version>
                <configuration>
                    <skipTests>false</skipTests>
                    <useFile>false</useFile>
                    <disableXmlReport>true</disableXmlReport>

                    <includes>
                        <include>**/*Test.*</include>
                        <include>**/*Suite.*</include>
                    </includes>
                </configuration>
            </plugin>
            <!-- enable scalatest -->
            <plugin>
                <groupId>org.scalatest</groupId>
                <artifactId>scalatest-maven-plugin</artifactId>
                <version>2.0.0</version>
                <configuration>
                    <reportsDirectory>${project.build.directory}/surefire-reports</reportsDirectory>

                    <junitxml>.</junitxml>
                    <filereports>TestSuite.txt</filereports>
                    <argLine>-Xmx1048m</argLine>
                </configuration>
                <executions>
                    <execution>
                        <id>test</id>
                        <goals>
                            <goal>test</goal>
                        </goals>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>

    <profiles>
        <profile>
            <id>dev</id>
            <activation>
                <activeByDefault>true</activeByDefault>
            </activation>
            <properties>
                <env>dev</env>
            </properties>
        </profile>
        <profile>
            <id>prd</id>
            <properties>
                <env>prd</env>
            </properties>
        </profile>
    </profiles>
</project>


assembly

<assembly>

    <id>bin</id>

    <formats>
        <format>zip</format>
    </formats>

    <baseDirectory>${project.artifactId}-${project.version}</baseDirectory>

    <fileSets>
        <fileSet>
            <directory>src/main/resources</directory>
            <outputDirectory>/apps/oozie/workflow/lib</outputDirectory>
            <includes>
                <include>*.jar</include>
                <include>libhadoop.so</include>
                <include></include>
            </includes>
        </fileSet>
        <fileSet>
            <directory>${project.build.directory}</directory>
            <outputDirectory>/apps/oozie/workflow/lib</outputDirectory>
            <includes>
                <include>*.jar</include>
                <include>lib/jcommander-1.72.jar</include>
                <include>lib/commons-cli-1.4.jar</include>
            </includes>
        </fileSet>
        <fileSet>
            <directory>src/main/hql</directory>
            <outputDirectory>/apps/hql</outputDirectory>
            <includes>
            	<include>create/**</include>
                <include>process/**</include>
                <include>*.hql</include>
            </includes>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </fileSet>
        <fileSet>
            <directory>src/main/bash</directory>
            <outputDirectory>/</outputDirectory>
            <includes>
                <include>*deploy*.sh</include>
            </includes>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </fileSet>
    </fileSets>

    <files>
        <file>
            <source>src/main/oozie/bundle/bundle.properties</source>
            <outputDirectory>/apps/oozie/bundle</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>
        <file>
            <source>src/main/oozie/bundle/bundle.xml</source>
            <outputDirectory>/apps/oozie/bundle</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <file>
            <source>src/main/oozie/coordinator/tcoj_coordianator.xml</source>
            <outputDirectory>/apps/oozie/coordinator</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <file>
            <source>src/main/oozie/workflow/tcoj_workflow.xml</source>
            <outputDirectory>/apps/oozie/workflow</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <!--TransCb-->

        <file>
            <source>src/main/oozie/coordinator/transcb_coordianator.xml</source>
            <outputDirectory>/apps/oozie/coordinator</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <file>
            <source>src/main/oozie/workflow/transcb_workflow.xml</source>
            <outputDirectory>/apps/oozie/workflow</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <!--RefEs-->

        <file>
            <source>src/main/oozie/coordinator/refes_coordianator.xml</source>
            <outputDirectory>/apps/oozie/coordinator</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <file>
            <source>src/main/oozie/workflow/refes_workflow.xml</source>
            <outputDirectory>/apps/oozie/workflow</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>
        <!--AxeMdp-->

        <file>
            <source>src/main/oozie/coordinator/axe_mdp_coordianator.xml</source>
            <outputDirectory>/apps/oozie/coordinator</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>

        <file>
            <source>src/main/oozie/workflow/axe_mdp_workflow.xml</source>
            <outputDirectory>/apps/oozie/workflow</outputDirectory>
            <lineEnding>unix</lineEnding>
            <filtered>true</filtered>
        </file>
    </files>
</assembly>