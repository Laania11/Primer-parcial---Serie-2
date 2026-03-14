
package com.banco.consumer;

import com.rabbitmq.client.*;
import java.net.URI;
import java.net.http.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.banco.consumer.model.Transaccion;

public class ConsumerApp {

    private static final String POST_URL =
    "https://7e0d9ogwzd.execute-api.us-east-1.amazonaws.com/default/guardarTransacciones";

    public static void main(String[] args) throws Exception {

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        String[] colas = {"BANRURAL","BAC","G&T"};

        ObjectMapper mapper = new ObjectMapper();

        for(String cola: colas){

            System.out.println("Atendiendo cola: "+cola);

            DeliverCallback callback = (tag,delivery)->{

                String msg = new String(delivery.getBody());
                Transaccion tx = mapper.readValue(msg,Transaccion.class);

                System.out.println("Procesando ID: "+tx.idTransaccion+" desde "+cola);

                try{

                    HttpClient client = HttpClient.newHttpClient();

                    HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(POST_URL))
                    .header("Content-Type","application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(msg))
                    .build();

                    HttpResponse<String> response =
                    client.send(request,HttpResponse.BodyHandlers.ofString());

                    if(response.statusCode()==200){
                        channel.basicAck(delivery.getEnvelope().getDeliveryTag(),false);
                        System.out.println("POST OK");
                    }else{
                        channel.basicPublish("","cola_errores",null,msg.getBytes());
                        System.out.println("POST ERROR -> cola_errores");
                    }

                }catch(Exception e){
                    channel.basicPublish("","cola_errores",null,msg.getBytes());
                    System.out.println("EXCEPCION -> cola_errores");
                }

            };

            channel.basicConsume(cola,false,callback,tag->{});
        }
    }
}
