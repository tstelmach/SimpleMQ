package MQ;
import java.io.FileInputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyStore;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

public class SSLSocketFactoryManager1 {
	
	/**
	 * 
	 * @param privKey
	 * @param privPassword
	 * @param trusted
	 * @param trustedPassword
	 * @return
	 * @throws IllegalArgumentException
	 * @throws IOException
	 * @throws GeneralSecurityException
	 * @see #getInstance(KeyStore, char[], KeyStore)
	 * @see #getKeyStore(String, char[])
	 */
	public static SSLSocketFactory getInstance(String privKey, String privPassword, String privType, 
			String trusted, String trustedPassword, String trustedType) 
			throws IllegalArgumentException, IOException, GeneralSecurityException {
		char[] privKeyPasswd = null;
		if( privPassword != null ) {
			privKeyPasswd = privPassword.toCharArray();
		}
		KeyStore privKeyStore = SSLSocketFactoryManager1.getKeyStore(privKey, privKeyPasswd, privType);
		
		KeyStore trustedStore = null;
		if( trusted != null ) {
			char[] trustedPasswd = null;
			if( trustedPassword != null ) {
				trustedPasswd = trustedPassword.toCharArray();
			}
			trustedStore = SSLSocketFactoryManager1.getKeyStore(trusted, trustedPasswd, trustedType);
		}
		
		return SSLSocketFactoryManager1.getInstance(privKeyStore, privKeyPasswd, trustedStore);
	}
	
	/**
	 * <p>Build an SSLSocketFactory around X509 keystores.</p>
	 * @param privKey the private keystore
	 * @param privKeyPasswd the password on the private keystore
	 * @param trusted the trusted keystore
	 * @return
	 * @throws GeneralSecurityException
	 */
	public static SSLSocketFactory getInstance(KeyStore privKey, char[] privKeyPasswd, KeyStore trusted)
			throws GeneralSecurityException {
		if( privKey == null ) {
			throw new IllegalArgumentException("private keystore cannot be null");
		}
		
	    KeyManagerFactory kmf = KeyManagerFactory.getInstance("SunX509");
	    kmf.init(privKey, privKeyPasswd);
	    
	    TrustManagerFactory tmf = null;
	    if( trusted != null ) {
		    tmf = TrustManagerFactory.getInstance("SunX509");
		    tmf.init(trusted);
	    }

	    SSLContext context = SSLContext.getInstance("SSL");
	    context.init(kmf.getKeyManagers(), tmf.getTrustManagers(), null);
	    return context.getSocketFactory();
	}
	
	/**
	 * <p>Load a JKS keystore from file.</p>
	 * @param filename
	 * @param password the keystore-password or <code>null</code>
	 * @param type
	 * @return
	 * @throws IOException
	 * @throws GeneralSecurityException
	 */
	public static KeyStore getKeyStore(String filename, char[] password, String type) throws IOException, GeneralSecurityException {
		if( filename == null ) {
			throw new IllegalArgumentException("must provide a filename\n");			
		}
		if( type == null ) {
			throw new IllegalArgumentException("must provide a keystore type");
		}
	    KeyStore ks = KeyStore.getInstance(type);
	    ks.load(new FileInputStream(filename), password);
	    return ks;
	}

}
