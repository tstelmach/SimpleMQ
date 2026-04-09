package MQ;


import java.io.*;
import java.util.Properties;

import com.ibm.mq.MQMessage;



public class SimpleMQ {
	
	private Properties config;

	public static void main(String[] args) {
		
		SimpleMQ smq = new SimpleMQ();
		
		try{			
			if ( args.length == 3 && (args[2].indexOf("test")>0) ){
				/************** TEST CONNECTION ********************/				
				//System.out.println("Test connection");
				smq.LoadPropertiesFile(args[1]);
				smq.MQConnectionTest();
				
				}
			else if( args.length == 4 && (args[0].indexOf("config")>0) && (args[2].indexOf("file")>0) ){
				/************** PUT MESSAGE ********************/								
				//System.out.println("Put message");
				smq.LoadPropertiesFile(args[1]);
				smq.MQSubmitFileorDirectory(args[3]);
				}
			else if( (args.length == 3 || args.length == 4)&& (args[0].indexOf("config")>0) && (args[2].indexOf("browse")>0) ){
				/************** GET MESSAGE ********************/								
				//System.out.println("Browse message");
				smq.LoadPropertiesFile(args[1]);
				if(args.length == 4){
					if((args[3].indexOf("hex")>0))
						smq.MQBrowseMessage("hex");
					}
				else
					smq.MQBrowseMessage("nonhex");
				}
			else if( (args.length == 3 || args.length == 4)&& (args[0].indexOf("config")>0) && (args[2].indexOf("get")>0) ){
				/************** GET MESSAGE ********************/								
				//System.out.println("Browse message");
				smq.LoadPropertiesFile(args[1]);
				if(args.length == 4){
					if((args[3].indexOf("hex")>0))
						smq.MQGetMessage("hex");
					}
				else
					smq.MQGetMessage("nonhex");
				}
			else if( (args.length == 3 || args.length == 4)&& (args[0].indexOf("config")>0) && (args[2].indexOf("delete")>0) ){
				/************** GET MESSAGE ********************/								

				smq.LoadPropertiesFile(args[1]);

				smq.MQDeleteMessages();

				}
			else{
				/************** INCORRECT RUN ********************/
				System.out.println("Correct usage for put: -config sampleconfig.txt -file samplemessage.txt");
				System.out.println("Correct usage for test: -config sampleconfig.txt -test");
				System.out.println("[IN DEV ] Correct usage for browse: -config sampleconfig.txt -browse [-hex]");
				System.out.println("[FAILED RUN]");
				System.exit(0);
				}
			
		}
		finally {
			System.out.println("[PASSED RUN]");
		}
	}
	
	public void MQConnectionTest() {
		System.out.println("[OPTION TEST]: Starting connection ...");
		
		final IbmMqAccess mq = new IbmMqAccess(config);
		
		mq.setupEnvAndStartQueue();
		
		mq.closeQueueAndQMgr();
		
		System.out.println("[OPTION TEST]: ... Finished testing MQ connection");
	}
	

	protected void LoadPropertiesFile(String fileName){
		File f = new File(fileName);
		if (!f.exists()) {
			System.out.println("[ERROR:Config file does not exist.]");
			System.exit(0);
		}
		
		Properties prop = new Properties();
		
		try{
			prop.load(new FileInputStream(fileName));
			config = prop;
			config.setProperty("FILENAME", removeExtention(f.getName()));
			}
		catch(IOException ex) {
			System.out.println("[ERROR:Could not load properties file.]");
    		ex.printStackTrace();
        }

	}	
	

	
	
	public void MQSubmitFileorDirectory(String fileName) {
		
		System.out.println("[OPTION FILE]: Put message ...");
		System.out.println("[METHOD MQSubmitFileorDirectory:]");
		final IbmMqAccess mq = new IbmMqAccess(config);
		
		try {
			
			
			File message = new File(fileName);
	
			if (!message.exists()) {
				System.out.println("[ERROR:Input file or directory does not exist.]");
				System.exit(0);
				}
			
			if(message.isDirectory()){				 
				if(message.list().length==0){
					System.out.println("[ERROR:Specified directory is empty.]");
				}else{
					//procedure to load messages from directory
					  for (File child : message.listFiles()) {     
						  if (".".equals(child.getName()) || "..".equals(child.getName())) {      
							  continue;  // Ignore the self and parent aliases.     
							  }
						  	//System.out.println("Filename is " + child.getName());
						    mq.setupEnvAndStartQueue();
						  
							FileReader f = new FileReader(child.getAbsolutePath());						
							
							//String temp = readWithString(f);
							
							MQMessage mQmessage = new MQMessage();	
							
							//mQmessage.writeBytes(temp);	
							//System.out.println(getBytesFromFile(new File(child.getAbsolutePath())));
							mQmessage.write(getBytesFromFile(new File(child.getAbsolutePath())));
							
							mq.setMessageOptions(mQmessage);
							
							System.out.printf("    [METHOD putMessage:](%s) \n",child.getName());
							
							mq.putMessage(mQmessage);
						
							System.out.println("        [RESULT CORRECT:] Message submitted from file " + child.getName());
							
							mq.closeQueueAndQMgr();
							//System.out.println("[RESULT CORRECT:] Connection closed.");
						  }
					  }						 
			}else{
				
				mq.setupEnvAndStartQueue();
				
				FileReader f = new FileReader(fileName); 
				
			//	String temp = readWithString(f);
				
				MQMessage mQmessage = new MQMessage();	
				
				//mQmessage.writeString(temp);
				mQmessage.write(getBytesFromFile(new File(fileName)));
				
				mq.setMessageOptions(mQmessage);
				
				mq.putMessage(mQmessage);
			
				System.out.println("  [RESULT CORRECT:] Message submitted.");
				
				mq.closeQueueAndQMgr();
		 
			}

			

			

			}		 
		catch (Exception e) {
			System.out.println(e.getLocalizedMessage());
		} finally {			
			try {
				//mq.closeQueueAndQMgr();
				//System.out.println("[FINALLY]: Closed connection.");
			} catch (Exception e) {
				System.out.println(e.getLocalizedMessage());
			}
		}
	} 
	
 

	static String readWithString(Reader fr)
			throws IOException {

			BufferedReader br = new BufferedReader(fr);
			String buffer, result = "";
			while ((buffer = br.readLine()) != null) {
			result = result + buffer;
			}

			return result;
			}


	
	public void MQBrowseMessage(String option) {
		
		System.out.println("[OPTION]: Browse messages ...");
		System.out.println("[METHOD MQBrowseMessage:]");
		
		final IbmMqAccess mq = new IbmMqAccess(config);
		
		try {
			mq.setupEnvAndOpenQueueForReading();
			
			File fOUTPUT_DIR = new File(mq.OUTPUT_DIR);
			
			if(fOUTPUT_DIR.exists()){
				System.out.println("  [INFO:] Deleting directory " + mq.OUTPUT_DIR);
				if(deleteDir(fOUTPUT_DIR))
					System.out.println("  [RESULT CORRECT:] Directory content deleted.");
				else 
					System.out.println("  [RESULT FAILED:] Directory NOT content deleted.");
				
				
				
			}		
			
			fOUTPUT_DIR.mkdir();
			
			mq.browseMessages(option);
			
			//System.out.println("[RESULT CORRECT:] Messages readed.");
			}		 
		catch (Exception e) {
			System.out.println(e.getLocalizedMessage());
		} finally {			
			try {
				mq.closeQueueAndQMgr();
				System.out.println("[OPTION FILE]: ... Finished testing MQ connection");
			} catch (Exception e) {
				System.out.println(e.getLocalizedMessage());
			}
		}
	} 

	public void MQGetMessage(String option) {
		
		System.out.println("[OPTION]: Get messages ...");
		System.out.println("[METHOD MQGetMessage:]");
		
		final IbmMqAccess mq = new IbmMqAccess(config);
		
		try {
			mq.setupEnvAndOpenQueueForGetting();
			System.out.println("  [INFO:] Deleting directory " + mq.OUTPUT_DIR);
			if(deleteDir(new File(mq.OUTPUT_DIR)))
				System.out.println("  [RESULT CORRECT:] Directory content deleted.");
			else 
				System.out.println("  [RESULT FAILED:] Directory NOT content deleted.");
			
			mq.getMessages(option);
			
			//System.out.println("[RESULT CORRECT:] Messages readed.");
			}		 
		catch (Exception e) {
			System.out.println(e.getLocalizedMessage());
		} finally {			
			try {
				mq.closeQueueAndQMgr();
				System.out.println("[OPTION FILE]: ... Finished testing MQ connection");
			} catch (Exception e) {
				System.out.println(e.getLocalizedMessage());
			}
		}
	} 
	
	public void MQDeleteMessages() {
		
		System.out.println("[OPTION]: Delete messages ...");
		System.out.println("[METHOD MQDeleteMessages:]");
		
		final IbmMqAccess mq = new IbmMqAccess(config);
		
		try {
			mq.setupEnvAndOpenQueueForGetting();
			System.out.println("  [INFO:] Deleting directory " + mq.OUTPUT_DIR);
			if(deleteDir(new File(mq.OUTPUT_DIR)))
				System.out.println("  [RESULT CORRECT:] Directory content deleted.");
			else 
				System.out.println("  [RESULT FAILED:] Directory NOT content deleted.");
			
			mq.deleteMessages();
			
			//System.out.println("[RESULT CORRECT:] Messages readed.");
			}		 
		catch (Exception e) {
			System.out.println(e.getLocalizedMessage());
		} finally {			
			try {
				mq.closeQueueAndQMgr();
				System.out.println("[OPTION FILE]: ... Finished testing MQ connection");
			} catch (Exception e) {
				System.out.println(e.getLocalizedMessage());
			}
		}
	} 
	
    public static boolean deleteDir(File dir) {
        if (dir.isDirectory()) {    	
            String files[] = dir.list();
        	 
     	   for (String temp : files) {
     	      //construct the file structure
     	      File fileDelete = new File(dir, temp);
     	      fileDelete.delete();
     	      //recursive delete
     	   }
        return true;
        }
   return false;
   }

    public static byte[] getBytesFromFile(File file) throws IOException {
        InputStream is = new FileInputStream(file);

        // Get the size of the file
        long length = file.length();

        // You cannot create an array using a long type.
        // It needs to be an int type.
        // Before converting to an int type, check
        // to ensure that file is not larger than Integer.MAX_VALUE.
        if (length > Integer.MAX_VALUE) {
            // File is too large
        }

        // Create the byte array to hold the data
        byte[] bytes = new byte[(int)length];

        // Read in the bytes
        int offset = 0;
        int numRead = 0;
        while (offset < bytes.length
               && (numRead=is.read(bytes, offset, bytes.length-offset)) >= 0) {
            offset += numRead;
        }

        // Ensure all the bytes have been read in
        if (offset < bytes.length) {
            throw new IOException("Could not completely read file "+file.getName());
        }

        // Close the input stream and return bytes
        is.close();
        return bytes;
    }

    public static String removeExtention(String filePath) {
        // These first few lines the same as Justin's
        File f = new File(filePath);

        // if it's a directory, don't remove the extention
        if (f.isDirectory()) return filePath;

        String name = f.getName();

        // Now we know it's a file - don't need to do any special hidden
        // checking or contains() checking because of:
        final int lastPeriodPos = name.lastIndexOf('.');
        if (lastPeriodPos <= 0)
        {
            // No period after first character - return name as it was passed in
            return filePath;
        }
        else
        {
            // Remove the last period and everything after it
            File renamed = new File(f.getParent(), name.substring(0, lastPeriodPos));
            return renamed.getPath();
        }
    }
    
}
